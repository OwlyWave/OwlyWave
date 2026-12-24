#!/usr/bin/env python3
"""The clone side of a clone of a Neon + RisingWave environment.

Takes the state file of the cut (`scripts/fork/clone_cut.py cut`) and produces a running clone:
a Neon branch of the upstream database at the cut `L`, and a RisingWave cluster restored from the
backup of the cut that reads the branch. See docs/fork/clone-neon-risingwave.md (design) and
docs/fork/evolutions/environment-clone-tool.md (usage).

Steps (each subcommand is idempotent and records its progress in the clone state file):

  prepare-feed  BEFORE the cut, on the production database: create the publication of the
                follower mode (every user table except the targets of the read sinks). It must
                exist before the slot `clone_feed` is created: pgoutput reads publications as of
                the position of each change, a publication created later is not found.
  branch        the branch of the database at `L`: created through the Neon API
                (`--neon-project`, key in the environment variable NEON_API_KEY), or given
                (`--branch-dsn`: an existing branch, or any Postgres that holds exactly the
                transactions committed before `L`). Then, before any write on the branch, create
                the slot `rw_clone`: its LSN certifies the cut for the CDC sources of the clone.
  restore       restore the backup of the cut as a clone (`risectl meta restore-meta --as-clone`)
                into a new, empty meta store, with connector overrides applied before the first
                start: every Postgres CDC source reads the branch (`hostname`, `port`,
                `username`, `password`, `slot.name = rw_clone`, `cdc.resume.cut.lsn`), sinks are
                redirected or paused according to the sink policy file. The clone never connects
                to the production systems, not even at its first start.
                With `--overrides-file`, only write the overrides file: the meta node of the clone
                restores the backup itself on an empty meta store (`--bootstrap-restore-*`).
  (the operator starts the clone nodes on the restored meta store, e.g. `risingwave standalone`)
  finish        on the running clone: check that each CDC source holds on the slot `rw_clone`,
                apply the sink policies (drop, resume the redirected sinks at their previous rate
                limit), lift the fences of the sources (`cdc.fence.lsn = ''`), and in follower
                mode (`--follow`) subscribe the branch to `clone_feed` on the production database.
  all           branch, restore, `--start-command`, wait for the clone, finish.

  template      print a file for `restore-meta --clone-overrides` that lists every source, sink and
                connection of the backup, with its present address (no credentials) and an empty
                decision to fill in. Restores nothing; needs `--cut-state` or `--backup-id`.

The restore refuses to write anything while an external object of the backup has no decision. The
CDC sources of the cut read the branch; the other sources are decided by `--source-overrides` or
`--keep-unlisted-sources`, the sinks and the connections by the sink policy file.

Sink policy file (JSON):

  {
    "default": "disable",
    "sinks": {
      "public.read_counts": {"policy": "redirect"},
      "public.read_jdbc": {"policy": "redirect", "properties": {"jdbc.url": "jdbc:postgresql://{host}:{port}/{database}"}},
      "public.facts": {"policy": "disable"},
      "public.debug": {"policy": "drop"},
      "public.on_connection": {"policy": "redirect", "properties": {}}
    },
    "connections": {
      "public.pg_conn": {"host": "{host}", "port": "{port}", "user": "{user}", "password": "{password}"},
      "public.registry": "keep"
    }
  }

  redirect  read sinks: write into the branch, same table names. Without `properties`, the
            `postgres` sink properties `host`, `port`, `user` and `password` take the values of
            the branch. `{host}`, `{port}`, `{user}`, `{password}`, `{database}` are replaced by
            the values of the branch. Paused until `finish`, then resumed at the rate limit they
            had before the cut. A sink created on a CONNECTION that is redirected in
            `connections` follows it: give it `"properties": {}`.
  disable   fact sinks: kept paused (`SINK_RATE_LIMIT = 0`, set before the first start): they
            keep their output in their log store and write nothing; reversible with
            `ALTER SINK ... SET SINK_RATE_LIMIT = DEFAULT` once they point somewhere harmless.
            Decoupled sinks only.
  keep      writes into the PRODUCTION target, as the production cluster does. Paused until
            `finish` if the cut had paused it.
  drop      paused before the first start, dropped by `finish`.
  `default` applies to every sink not listed: only `disable`. A sink that writes into the
  production target is always named.
  `connections`: the new options of each CONNECTION (`{host}`, ... as above), or "keep": a sink
  created on it in the clone then writes into the production system.

Only needs `psql`, `risingwave risectl` and the Python standard library. Passwords and the Neon
API key are never printed nor written to the state file.
"""

import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

CLONE_SLOT = "rw_clone"
FEED_SLOT = "clone_feed"
SUBSCRIPTION = "clone_follow"
NEON_API = "https://console.neon.tech/api/v2"


def log(message):
    print(f"[clone-env {time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


def parse_lsn(text):
    high, low = text.strip().split("/")
    return (int(high, 16) << 32) + int(low, 16)


def format_lsn(value):
    return f"{value >> 32:X}/{value & 0xFFFFFFFF:X}"


def quote_ident(name):
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value):
    return "'" + value.replace("'", "''") + "'"


def split_name(name):
    """`schema.name` or `name` (schema `public`), unquoted."""
    parts = name.split(".", 1)
    return (parts[0], parts[1]) if len(parts) == 2 else ("public", parts[0])


def qualified(name):
    schema, rel = split_name(name)
    return f"{quote_ident(schema)}.{quote_ident(rel)}"


def parse_dsn(dsn):
    """host, port, user, password, dbname of a libpq URI or key=value connection string."""
    if dsn.startswith(("postgres://", "postgresql://")):
        url = urllib.parse.urlsplit(dsn)
        query = dict(urllib.parse.parse_qsl(url.query))
        return {
            "host": url.hostname or query.get("host", "localhost"),
            "port": str(url.port or query.get("port", 5432)),
            "user": urllib.parse.unquote(url.username or query.get("user", "")),
            "password": urllib.parse.unquote(url.password or query.get("password", "")),
            "dbname": urllib.parse.unquote(url.path.lstrip("/")) or query.get("dbname", ""),
        }
    params = {}
    for item in shlex.split(dsn):
        key, _, value = item.partition("=")
        params[key] = value
    return {
        "host": params.get("host", "localhost"),
        "port": params.get("port", "5432"),
        "user": params.get("user", ""),
        "password": params.get("password", ""),
        "dbname": params.get("dbname", ""),
    }


def redact_sql(sql):
    """A statement for an error message: the connection string of a subscription is hidden."""
    marker = " CONNECTION '"
    if marker in sql:
        head, _, tail = sql.partition(marker)
        return head + " CONNECTION '***' " + tail.split("' ", 1)[-1]
    return sql


def redact(conn):
    return {k: ("***" if k == "password" and v else v) for k, v in conn.items()}


def strip_password(dsn):
    """The connection string without its password, and the password."""
    if dsn.startswith(("postgres://", "postgresql://")):
        url = urllib.parse.urlsplit(dsn)
        password = urllib.parse.unquote(url.password or "")
        netloc = url.netloc.rsplit("@", 1)
        if len(netloc) == 2:
            userinfo = netloc[0].split(":", 1)[0]
            netloc = f"{userinfo}@{netloc[1]}"
        else:
            netloc = netloc[0]
        query = [(k, v) for k, v in urllib.parse.parse_qsl(url.query) if k != "password"]
        password = password or dict(urllib.parse.parse_qsl(url.query)).get("password", "")
        return (
            urllib.parse.urlunsplit(
                (url.scheme, netloc, url.path, urllib.parse.urlencode(query), url.fragment)
            ),
            password,
        )
    items = shlex.split(dsn)
    password = next((i.partition("=")[2] for i in items if i.startswith("password=")), "")
    return " ".join(shlex.quote(i) for i in items if not i.startswith("password=")), password


class Psql:
    """Runs statements with `psql`, one session per call. A password is passed in the
    environment (PGPASSWORD), never on the command line."""

    def __init__(self, dsn=None, args=(), env=None):
        self.args = list(args)
        self.env = dict(env if env is not None else os.environ)
        if dsn is not None:
            dsn, password = strip_password(dsn)
            self.args = ["-d", dsn]
            if password:
                self.env["PGPASSWORD"] = password

    def run(self, sql):
        result = subprocess.run(
            # The statement goes through stdin: it may hold a connection string.
            ["psql", "-X", "-q", "-t", "-A", "-v", "ON_ERROR_STOP=1", *self.args],
            input=sql,
            capture_output=True,
            text=True,
            env=self.env,
        )
        if result.returncode != 0:
            raise RuntimeError(f"`{redact_sql(sql)}` failed: {result.stderr.strip()}")
        if result.stderr.strip():
            log(result.stderr.strip())
        return [line for line in result.stdout.splitlines() if line != ""]

    def value(self, sql):
        rows = self.run(sql)
        return rows[0] if rows else None


def risingwave(args):
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    env["PGPASSWORD"] = args.rw_password
    return Psql(
        args=["-h", args.rw_host, "-p", str(args.rw_port), "-U", args.rw_user, "-d", args.rw_database],
        env=env,
    )


class State:
    def __init__(self, path):
        self.path = path
        self.data = {}
        if os.path.exists(path):
            with open(path) as f:
                self.data = json.load(f)

    def save(self):
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(self.data, f, indent=2)
        os.replace(tmp, self.path)


def load_cut_state(path):
    with open(path) as f:
        cut = json.load(f)
    if cut.get("phase") not in ("cut", "thawed") or "backup_id" not in cut or "cut_lsn" not in cut:
        raise RuntimeError(f"{path} is not the state of a completed cut (phase {cut.get('phase')})")
    return cut


def wait_until(what, timeout, interval, check):
    deadline = time.monotonic() + timeout
    while True:
        done, detail = check()
        if done:
            return
        if time.monotonic() > deadline:
            raise RuntimeError(f"timeout after {timeout}s waiting for {what}: {detail}")
        time.sleep(interval)


# ---------------------------------------------------------------------------------------------
# Neon


class Neon:
    """The few calls of the Neon API the clone needs. The key is read from NEON_API_KEY and only
    ever sent in the Authorization header."""

    def __init__(self, project, api=NEON_API):
        key = os.environ.get("NEON_API_KEY")
        if not key:
            raise RuntimeError("--neon-project needs the API key in the environment variable NEON_API_KEY")
        self.key = key
        self.project = project
        self.api = api.rstrip("/")

    def call(self, method, path, body=None):
        request = urllib.request.Request(
            f"{self.api}/projects/{urllib.parse.quote(self.project)}{path}",
            method=method,
            data=None if body is None else json.dumps(body).encode(),
            headers={
                "Authorization": f"Bearer {self.key}",
                "Accept": "application/json",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return json.load(response)
        except urllib.error.HTTPError as e:
            detail = e.read().decode(errors="replace")[:500]
            raise RuntimeError(f"Neon API {method} {path}: HTTP {e.code} {detail}") from None

    def find_branch(self, name):
        branches = self.call("GET", f"/branches?search={urllib.parse.quote(name)}").get("branches", [])
        return next((b for b in branches if b.get("name") == name), None)

    def create_branch(self, name, parent_lsn, parent_id=None):
        branch = {"name": name, "parent_lsn": parent_lsn}
        if parent_id:
            branch["parent_id"] = parent_id
        response = self.call(
            "POST", "/branches", {"branch": branch, "endpoints": [{"type": "read_write"}]}
        )
        self.wait_operations([op["id"] for op in response.get("operations", [])])
        return response["branch"]

    def wait_operations(self, ids, timeout=600):
        for op_id in ids:

            def finished():
                op = self.call("GET", f"/operations/{op_id}")["operation"]
                if op["status"] in ("failed", "error", "cancelled"):
                    raise RuntimeError(f"Neon operation {op_id} ({op.get('action')}): {op['status']}")
                return op["status"] in ("finished", "skipped"), op["status"]

            wait_until(f"Neon operation {op_id}", timeout, 2, finished)

    def connection_uri(self, branch_id, database, role):
        query = urllib.parse.urlencode(
            {"branch_id": branch_id, "database_name": database, "role_name": role, "pooled": "false"}
        )
        return self.call("GET", f"/connection_uri?{query}")["uri"]


def branch_dsn(args, state):
    """The connection string of the branch (never stored: it holds the password)."""
    branch = state.data.get("branch", {})
    if args.branch_dsn:
        return args.branch_dsn
    if branch.get("neon_branch_id"):
        if not args.neon_project:
            raise RuntimeError("the branch was created through Neon: pass --neon-project again")
        neon = Neon(args.neon_project, args.neon_api)
        return neon.connection_uri(branch["neon_branch_id"], args.neon_database, args.neon_role)
    raise RuntimeError("no branch: run `branch` first, with --branch-dsn or --neon-project")


# ---------------------------------------------------------------------------------------------
# Steps


def user_tables(pg):
    return pg.run(
        "SELECT n.nspname || '.' || c.relname FROM pg_catalog.pg_class c "
        "JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition "
        "AND n.nspname NOT IN ('pg_catalog', 'information_schema') "
        "AND n.nspname NOT LIKE 'pg_toast%' AND n.nspname NOT LIKE 'pg_temp%' "
        "ORDER BY 1"
    )


def prepare_feed(args, state):
    prod = Psql(args.prod_dsn)
    excluded = {".".join(split_name(t)) for t in args.exclude_tables}
    exists = prod.value(
        f"SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = {quote_literal(args.feed_publication)}"
    )
    if exists:
        tables = prod.run(
            "SELECT schemaname || '.' || tablename FROM pg_catalog.pg_publication_tables "
            f"WHERE pubname = {quote_literal(args.feed_publication)} ORDER BY 1"
        )
        wrong = sorted(excluded.intersection(tables))
        if wrong:
            raise RuntimeError(
                f"publication {args.feed_publication} already exists and publishes excluded tables "
                f"{wrong}: drop it or remove them"
            )
        log(f"publication {args.feed_publication} exists ({len(tables)} tables)")
    else:
        tables = args.feed_tables or [t for t in user_tables(prod) if t not in excluded]
        if not tables:
            raise RuntimeError("no table to publish")
        log(f"creating publication {args.feed_publication} on {len(tables)} tables")
        prod.run(
            f"CREATE PUBLICATION {quote_ident(args.feed_publication)} FOR TABLE "
            + ", ".join(qualified(t) for t in tables)
        )
    state.data["feed"] = {"publication": args.feed_publication, "tables": tables}
    state.save()


def branch(args, state, cut):
    data = state.data
    cut_lsn = cut["cut_lsn"]
    info = data.get("branch")
    if info and info.get("cut_lsn") != cut_lsn:
        raise RuntimeError(f"the clone state belongs to another cut ({info.get('cut_lsn')})")
    if args.neon_project:
        neon = Neon(args.neon_project, args.neon_api)
        name = args.neon_branch_name or f"clone-{cut['backup_id']}"
        existing = neon.find_branch(name)
        if existing:
            if existing.get("parent_lsn") != cut_lsn:
                raise RuntimeError(
                    f"Neon branch {name} exists at {existing.get('parent_lsn')}, not at the cut {cut_lsn}"
                )
            branch_id = existing["id"]
            log(f"Neon branch {name} ({branch_id}) already exists at {cut_lsn}")
        else:
            log(f"creating the Neon branch {name} at {cut_lsn}")
            branch_id = neon.create_branch(name, cut_lsn, args.neon_parent_branch)["id"]
        data["branch"] = {"mode": "neon", "neon_branch_id": branch_id, "name": name, "cut_lsn": cut_lsn}
        dsn = neon.connection_uri(branch_id, args.neon_database, args.neon_role)
    elif args.branch_dsn:
        data["branch"] = {"mode": "dsn", "cut_lsn": cut_lsn}
        dsn = args.branch_dsn
    else:
        raise RuntimeError("branch needs --neon-project or --branch-dsn")
    conn = parse_dsn(dsn)
    data["branch"].update({k: v for k, v in conn.items() if k != "password"})
    state.save()

    pg = Psql(dsn)
    # A branch does not inherit replication slots: finding the slot of the cut means this is the
    # production database.
    if pg.value(
        f"SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name = {quote_literal(cut['slot']['name'])}"
        if cut.get("slot")
        else "SELECT NULL"
    ):
        raise RuntimeError(
            f"the branch has the slot {cut['slot']['name']} of the cut: it is the production "
            "database, not a branch"
        )
    current = parse_lsn(pg.value("SELECT pg_catalog.pg_current_wal_lsn()"))
    if current < parse_lsn(cut_lsn):
        raise RuntimeError(
            f"the branch is at {format_lsn(current)}, before the cut {cut_lsn}: not a branch at the cut"
        )
    slot = pg.value(
        "SELECT confirmed_flush_lsn FROM pg_catalog.pg_replication_slots "
        f"WHERE slot_name = {quote_literal(args.clone_slot)}"
    )
    if slot:
        if data.get("clone_slot", {}).get("lsn") != slot:
            raise RuntimeError(
                f"slot {args.clone_slot} already exists on the branch at {slot}, not created by this "
                "tool: its position does not certify the cut. Drop it and recreate the branch."
            )
        log(f"slot {args.clone_slot} already created at {slot}")
    else:
        if data.get("clone_slot"):
            raise RuntimeError(f"slot {args.clone_slot} recorded in the state is missing on the branch")
        lsn = pg.value(
            "SELECT lsn FROM pg_catalog.pg_create_logical_replication_slot("
            f"{quote_literal(args.clone_slot)}, 'pgoutput')"
        )
        data["clone_slot"] = {"name": args.clone_slot, "lsn": lsn}
        log(f"slot {args.clone_slot} created at {lsn}")
    data["phase"] = "branched"
    state.save()


def load_sink_policies(path):
    if not path:
        return {"default": "disable", "sinks": {}, "connections": {}}
    with open(path) as f:
        policies = json.load(f)
    unknown = set(policies) - {"default", "sinks", "connections"}
    if unknown:
        raise RuntimeError(f"unknown keys in the sink policy file: {sorted(unknown)}")
    policies.setdefault("default", "disable")
    policies.setdefault("sinks", {})
    policies.setdefault("connections", {})
    if policies["default"] != "disable":
        raise RuntimeError("the default sink policy must be `disable`: give `keep` to each sink "
                           "that the clone lets write into the production target")
    for name, sink in policies["sinks"].items():
        if sink.get("policy") not in ("redirect", "disable", "keep", "drop"):
            raise RuntimeError(f"sink {name}: policy must be redirect, disable, keep or drop")
        if sink["policy"] == "keep" and (sink.get("properties") or sink.get("format_encode")):
            raise RuntimeError(f"sink {name}: a sink that is kept has no new options")
    return policies


def load_source_overrides(path):
    """The sources that are not in the cut (Kafka, ...): "keep", or the new properties, with the
    schema registry in `format_encode`, as in the overrides file of the restore."""
    if not path:
        return {}
    with open(path) as f:
        return json.load(f)


def build_overrides(state, cut, conn, policies, source_overrides, keep_unlisted_sources):
    lsn = state.data["clone_slot"]["lsn"]
    values = {
        "host": conn["host"],
        "port": conn["port"],
        "user": conn["user"],
        "password": conn["password"],
        "database": conn["dbname"],
    }
    sources = {}
    for source in cut["sources"]:
        sources[source["name"]] = {
            "hostname": conn["host"],
            "port": conn["port"],
            "username": conn["user"],
            "password": conn["password"],
            "slot.name": state.data["clone_slot"]["name"],
            "cdc.resume.cut.lsn": lsn,
            # Still holding at the cut until `finish`.
            "cdc.fence.lsn": cut["cut_lsn"],
        }
    for name, override in source_overrides.items():
        same = next((s for s in sources if split_name(s) == split_name(name)), name)
        if isinstance(override, str):
            if same in sources:
                raise RuntimeError(f"source {name} is in the cut: it reads the branch")
            sources[same] = override
        else:
            sources[same] = {**sources.get(same, {}), **override}
    sinks = {}
    paused = {split_name(s["name"]) for s in cut.get("paused_sinks", [])}
    for name, sink in policies["sinks"].items():
        if sink["policy"] == "keep" and split_name(name) not in paused:
            sinks[name] = "keep"
            continue
        # A kept sink that the cut had paused starts paused, and is resumed by `finish`.
        override = {"rate_limit": 0}
        if sink.get("format_encode"):
            override["format_encode"] = sink["format_encode"]
        if sink["policy"] == "redirect":
            # `finish` resumes it: it must not lead to the production target.
            override["redirected"] = True
            template = sink.get("properties", {
                "host": "{host}",
                "port": "{port}",
                "user": "{user}",
                "password": "{password}",
            })
            override["properties"] = {k: v.format(**values) for k, v in template.items()}
        elif sink.get("properties"):
            override["properties"] = {k: v.format(**values) for k, v in sink["properties"].items()}
        sinks[name] = override
    return {
        "sources": sources,
        "sinks": sinks,
        "connections": {
            name: decision if isinstance(decision, str)
            else {k: v.format(**values) for k, v in decision.items()}
            for name, decision in policies["connections"].items()
        },
        "require_all_postgres_cdc_sources": True,
        "keep_unlisted_sources": keep_unlisted_sources,
        "pause_unlisted_sinks": policies["default"] == "disable",
    }


def restore(args, state, cut):
    data = state.data
    if data.get("phase") not in ("branched", "restored"):
        raise RuntimeError(f"the clone state is in phase {data.get('phase')}: run `branch` first")
    if data.get("phase") == "restored" and not args.force:
        log("already restored (pass --force to restore again into a new meta store)")
        return
    if cut.get("object_id_floor") is None:
        raise RuntimeError("the cut state has no object_id_floor (run the cut with --risectl)")
    conn = parse_dsn(branch_dsn(args, state))
    policies = load_sink_policies(args.sink_policies)
    source_overrides = load_source_overrides(args.source_overrides)
    overrides = build_overrides(
        state, cut, conn, policies, source_overrides, args.keep_unlisted_sources
    )
    command = [
        *args.risectl.split(),
        "meta",
        "restore-meta",
        *shlex.split(args.restore_args),
        "--meta-snapshot-id",
        str(cut["backup_id"]),
        "--as-clone",
        "--clone-base-object-id-floor",
        str(cut["object_id_floor"]),
    ]
    # The restore refuses a backup that production does not protect against deletion
    # (`clone_cut.py` protects it); it reads the protection from the backup storage itself.
    if args.allow_unprotected:
        command.append("--clone-base-allow-unprotected")
    redacted = {
        kind: {n: o if isinstance(o, str) else redact_props(o) for n, o in overrides[kind].items()}
        for kind in ("sources", "sinks", "connections")
    }
    data["overrides"] = redacted
    state.save()
    if args.dry_run:
        log("dry run: " + " ".join(command) + " --clone-overrides <file>")
        print(json.dumps(redacted, indent=2))
        return
    if args.overrides_file:
        # The meta node of the clone restores the backup itself (`--bootstrap-restore-*`).
        fd = os.open(args.overrides_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(overrides, f)
        bootstrap = {
            "backup_id": cut["backup_id"],
            "object_id_floor": cut["object_id_floor"],
            "overrides_file": args.overrides_file,
            "allow_unprotected": args.allow_unprotected,
        }
        log("overrides written for the bootstrap of the meta node: "
            f"--bootstrap-restore-backup-id {bootstrap['backup_id']} "
            f"--bootstrap-restore-object-id-floor {bootstrap['object_id_floor']} "
            f"--bootstrap-restore-clone-overrides {args.overrides_file} "
            + ("--bootstrap-restore-allow-unprotected " if args.allow_unprotected else "")
            + "(the file holds passwords: delete it after the bootstrap)")
        data["restore"] = {"bootstrap": bootstrap}
        data["phase"] = "restored"
        state.save()
        return
    fd, path = tempfile.mkstemp(prefix="clone-overrides-", suffix=".json")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(overrides, f)
        log("restoring backup %s as a clone" % cut["backup_id"])
        result = subprocess.run(
            [*command, "--clone-overrides", path], capture_output=True, text=True
        )
    finally:
        os.unlink(path)
    applied = [l for l in result.stdout.splitlines() if l.startswith("clone override:")]
    if result.returncode != 0:
        tail = "\n".join((result.stdout + result.stderr).splitlines()[-30:])
        raise RuntimeError(f"restore-meta failed:\n{tail}")
    for line in applied:
        log(line)
    data["restore"] = {"applied": applied}
    data["phase"] = "restored"
    state.save()


def template(args, cut):
    """Prints a file for `--clone-overrides`: every external object, with an empty decision."""
    command = [
        *args.risectl.split(),
        "meta",
        "restore-meta",
        *shlex.split(args.restore_args),
        "--meta-snapshot-id",
        str(args.backup_id or cut["backup_id"]),
        "--clone-overrides-template",
    ]
    result = subprocess.run(command, capture_output=True, text=True)
    if result.returncode != 0:
        tail = "\n".join((result.stdout + result.stderr).splitlines()[-30:])
        raise RuntimeError(f"restore-meta failed:\n{tail}")
    lines = result.stdout.splitlines()
    # The log lines of risectl may surround the file.
    print("\n".join(lines[lines.index("{"):lines.index("}") + 1]))


def redact_props(props):
    """Hides the credentials, those of the nested `format_encode` and of the URLs included."""
    hidden = ("password", "secret", "access_key", "access.key", "token")

    def redact_value(key, value):
        if isinstance(value, dict):
            return redact_props(value)
        if any(word in key for word in hidden):
            return "***"
        if isinstance(value, str) and key.startswith("schema."):
            return ",".join(re.sub(r"[?#].*", "", re.sub(r"^(\w+://)?.*@", r"\1", url))
                            for url in value.split(","))
        return value

    return {k: redact_value(k, v) for k, v in props.items()}


def finish(args, state, cut):
    data = state.data
    if data.get("phase") not in ("restored", "finished"):
        raise RuntimeError(f"the clone state is in phase {data.get('phase')}: run `restore` first")
    rw = risingwave(args)
    dsn = branch_dsn(args, state)
    pg = Psql(dsn)
    slot = data["clone_slot"]["name"]

    # The sources of the clone hold at the cut on the slot of the branch: their readers keep the
    # replication connection open.
    def connected():
        active = pg.value(
            f"SELECT active FROM pg_catalog.pg_replication_slots WHERE slot_name = {quote_literal(slot)}"
        )
        return active == "t", active

    if data.get("phase") == "restored":
        wait_until(f"the clone to read the slot {slot} of the branch", args.timeout, 2, connected)
        log(f"the clone reads the slot {slot} of the branch")

    policies = load_sink_policies(args.sink_policies)
    previous = {
        split_name(s["name"]): s.get("previous_rate_limit") for s in cut.get("paused_sinks", [])
    }
    for name, sink in policies["sinks"].items():
        exists = rw.value(
            "SELECT 1 FROM rw_catalog.rw_sinks s JOIN rw_catalog.rw_schemas n ON s.schema_id = n.id "
            f"WHERE s.name = {quote_literal(split_name(name)[1])} AND n.name = {quote_literal(split_name(name)[0])}"
        )
        if sink["policy"] == "drop":
            if exists:
                log(f"dropping sink {name}")
                rw.run(f"DROP SINK {qualified(name)}")
        elif not exists:
            raise RuntimeError(f"sink {name} not found on the clone")
        elif sink["policy"] == "keep" and split_name(name) not in previous:
            log(f"sink {name} writes into the production target")
        elif sink["policy"] in ("redirect", "keep"):
            value = previous.get(split_name(name))
            value = "DEFAULT" if value is None else str(value)
            target = "redirected" if sink["policy"] == "redirect" else "production"
            log(f"resuming the sink {name} on its {target} target (SINK_RATE_LIMIT = {value})")
            rw.run(f"ALTER SINK {qualified(name)} SET SINK_RATE_LIMIT = {value}")
        else:
            log(f"sink {name} stays paused")

    for source in cut["sources"]:
        log(f"lifting the fence of source {source['name']}")
        rw.run(f"ALTER SOURCE {qualified(source['name'])} CONNECTOR WITH (cdc.fence.lsn = '')")

    if args.follow:
        feed_dsn = args.feed_dsn or os.environ.get("CLONE_FEED_DSN")
        if not feed_dsn:
            raise RuntimeError("--follow needs --feed-dsn (or CLONE_FEED_DSN): the production database as the branch reaches it")
        publication = args.feed_publication
        exists = pg.value(
            f"SELECT 1 FROM pg_catalog.pg_subscription WHERE subname = {quote_literal(SUBSCRIPTION)}"
        )
        if exists:
            log(f"subscription {SUBSCRIPTION} already exists")
        else:
            log(f"subscribing the branch to {FEED_SLOT} (publication {publication})")
            pg.run(
                f"CREATE SUBSCRIPTION {SUBSCRIPTION} CONNECTION {quote_literal(feed_dsn)} "
                f"PUBLICATION {quote_ident(publication)} WITH (create_slot = false, "
                f"slot_name = {quote_literal(cut['slot']['name'] if cut.get('slot') else FEED_SLOT)}, "
                "copy_data = false, enabled = true)"
            )
        data["follow"] = {"subscription": SUBSCRIPTION, "publication": publication}
    data["phase"] = "finished"
    state.save()


def start(args):
    log_file = open(args.start_log, "a")
    process = subprocess.Popen(
        args.start_command, shell=True, stdout=log_file, stderr=subprocess.STDOUT, start_new_session=True
    )
    log(f"clone started (pid {process.pid}, log {args.start_log})")
    rw = risingwave(args)

    def up():
        if process.poll() is not None:
            raise RuntimeError(f"the clone exited with {process.returncode}, see {args.start_log}")
        try:
            return rw.value("SELECT 1") == "1", None
        except RuntimeError as e:
            return False, str(e)[-200:]

    wait_until("the clone frontend", args.timeout, 2, up)


def summary(state, cut):
    data = state.data
    return {
        "phase": data.get("phase"),
        "cut_lsn": cut["cut_lsn"],
        "backup_id": cut["backup_id"],
        "branch": redact(data.get("branch", {})),
        "clone_slot": data.get("clone_slot"),
        "overrides": data.get("overrides"),
        "follow": data.get("follow"),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("command", choices=["prepare-feed", "branch", "template", "restore", "finish", "all"])
    parser.add_argument("--state", help="state file of the clone (JSON), needed except by template")
    parser.add_argument("--backup-id", help="template: the backup, instead of --cut-state")
    parser.add_argument("--cut-state", help="state file of the cut (scripts/fork/clone_cut.py)")
    parser.add_argument("--dry-run", action="store_true", help="restore: print the overrides only")
    parser.add_argument("--force", action="store_true", help="restore again")
    parser.add_argument("--overrides-file", help="restore: write the overrides file for a meta node "
                        "that restores the backup itself (--bootstrap-restore-clone-overrides) "
                        "instead of running restore-meta; it holds passwords (mode 0600)")
    parser.add_argument("--timeout", type=int, default=300)
    # Branch.
    parser.add_argument("--branch-dsn", help="connection string of an existing branch at the cut")
    parser.add_argument("--neon-project", help="Neon project id (API key in NEON_API_KEY)")
    parser.add_argument("--neon-api", default=NEON_API)
    parser.add_argument("--neon-parent-branch", help="parent branch id (default: the default branch)")
    parser.add_argument("--neon-branch-name", help="default: clone-<backup id>")
    parser.add_argument("--neon-database", default="neondb")
    parser.add_argument("--neon-role", default="neondb_owner")
    parser.add_argument("--clone-slot", default=CLONE_SLOT)
    # Follower mode.
    parser.add_argument("--prod-dsn", help="prepare-feed: the production database")
    parser.add_argument("--feed-publication", default=FEED_SLOT)
    parser.add_argument("--exclude-tables", default="", help="prepare-feed: comma separated "
                        "tables not to replicate (the targets of the read sinks)")
    parser.add_argument("--feed-tables", default="", help="prepare-feed: comma separated tables "
                        "to replicate (default: every user table not excluded)")
    parser.add_argument("--follow", action="store_true", help="finish: subscribe the branch")
    parser.add_argument("--feed-dsn", help="finish --follow: the production database as the "
                        "branch reaches it (or CLONE_FEED_DSN)")
    # RisingWave.
    parser.add_argument("--sink-policies", help="sink policy file (JSON)")
    parser.add_argument("--keep-unlisted-sources", action="store_true",
                        help="restore: the sources that are neither in the cut nor in "
                        "--source-overrides stay on the production systems, if they only read them")
    parser.add_argument("--source-overrides", help="restore: other sources, \"keep\" or new properties (JSON: "
                        "{\"public.src\": {\"properties.bootstrap.server\": \"...\", \"format_encode\": "
                        "{\"schema.registry\": \"...\"}}}); a redirected source or sink needs its own "
                        "schema registry")
    parser.add_argument("--risectl", default="risingwave risectl")
    parser.add_argument("--restore-args", default="", help="restore-meta arguments of the new meta "
                        "store and storage: --meta-store-type, --sql-endpoint, --backup-storage-url, "
                        "--backup-storage-directory, --hummock-storage-url, "
                        "--hummock-storage-directory, --overwrite-hummock-storage-endpoint, "
                        "--overwrite-backup-storage-url, --overwrite-backup-storage-directory, ...")
    parser.add_argument("--allow-unprotected", action="store_true",
                        help="restore: accept a backup that production does not protect against "
                        "deletion (deleting it would break the clone)")
    parser.add_argument("--start-command", help="all: shell command that starts the clone nodes")
    parser.add_argument("--start-log", default="clone-nodes.log")
    parser.add_argument("--rw-host", default="localhost", help="the clone frontend")
    parser.add_argument("--rw-port", default="4566")
    parser.add_argument("--rw-user", default="root")
    parser.add_argument("--rw-password", default="")
    parser.add_argument("--rw-database", default="dev")
    args = parser.parse_args()
    args.exclude_tables = [t for t in args.exclude_tables.split(",") if t]
    args.feed_tables = [t for t in args.feed_tables.split(",") if t]

    if args.command == "template":
        if not (args.cut_state or args.backup_id):
            parser.error("template needs --cut-state or --backup-id")
        try:
            template(args, load_cut_state(args.cut_state) if args.cut_state else None)
        except RuntimeError as e:
            log(f"FAILED: {e}")
            return 1
        return 0
    if not args.state:
        parser.error(f"{args.command} needs --state")
    state = State(args.state)
    cut = None
    try:
        if args.command == "prepare-feed":
            if not args.prod_dsn:
                parser.error("prepare-feed needs --prod-dsn")
            prepare_feed(args, state)
            print(json.dumps(state.data.get("feed"), indent=2))
            return 0
        if not args.cut_state:
            parser.error(f"{args.command} needs --cut-state")
        cut = load_cut_state(args.cut_state)
        if args.command in ("branch", "all"):
            branch(args, state, cut)
        if args.command in ("restore", "all"):
            restore(args, state, cut)
        if args.command == "all" and not args.dry_run:
            if not args.start_command:
                parser.error("all needs --start-command")
            start(args)
        if args.command in ("finish", "all") and not args.dry_run:
            finish(args, state, cut)
    except RuntimeError as e:
        log(f"FAILED: {e}")
        if cut:
            print(json.dumps(summary(state, cut), indent=2))
        return 1
    print(json.dumps(summary(state, cut), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
