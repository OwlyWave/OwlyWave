#!/usr/bin/env python3
"""The cut of a clone of a Neon + RisingWave environment, on the production cluster.

Takes a hot backup of RisingWave whose state matches exactly the position `L` of a new logical
replication slot of the upstream Postgres, while production keeps running (the sinks and the CDC
sources only pause for a few seconds). See docs/fork/evolutions/environment-clone-cut.md.

Steps (each subcommand is idempotent and records its progress in the state file):

  freeze   pause the given sinks (`SINK_RATE_LIMIT = 0`), wait until every sink is quiesced
           (`rw_catalog.rw_sink_pause_status`), then hold the given Postgres CDC sources where
           they are (`cdc.fence.lsn = '0/0'`).
  (the operator creates the slot on the upstream database: its LSN is the cut `L`)
  fence    move the fence of the sources to `L`, wait until the committed offset of every
           source is exactly `L`, force a checkpoint and take a meta backup.
  thaw     lift the fences and restore the previous rate limits of the sinks.
  cut      all of the above, creating the slot itself; on failure, thaw and drop the slot.
  release  release the protection of the backup (see below), once the clone has detached its
           base layer and restarted all its nodes, or has been deleted.

`fence` (and `cut`) protects the backup against deletion on behalf of the clone
(`risectl meta protect-meta-snapshot`, holder `--clone-name`): the clone reads the objects the
backup pins from production's data directory, and production refuses to delete a protected
backup (`DELETE META SNAPSHOTS`, `risectl meta delete-meta-snapshots`). `release` lifts it. A cut
that fails after the backup releases it. It needs `--risectl`; `--allow-unprotected` takes the
backup without protecting it: the restore of a clone then refuses it by default.
A state file belongs to one clone: `freeze` refuses it while its backup is still protected.

With `--deadline-seconds N`, the pauses and the fences carry a deadline N seconds after the
start of `freeze` (`SINK_RATE_LIMIT = 0 UNTIL ...`, `cdc.fence.deadline`): if this script dies
in the middle of the cut, the meta node resumes the sinks and lifts the fences by itself at the
deadline. An expired pause or fence invalidates the cut, which `fence` detects, also after the
backup (`rw_sink_pause_status.rate_limit_expired`, `rw_cdc_fence_status.expired_fence_lsn`).

The final state (printed as JSON, and kept in the state file) holds what the clone needs: the
cut LSN, the backup id, the object id floor, the paused sinks and the offsets of the sources.

Only needs `psql` (and `risingwave risectl` for the object id floor and the protection of the
backup).
"""

import argparse
import datetime
import json
import os
import subprocess
import sys
import time

HOLD_LSN = "0/0"


def log(message):
    print(f"[clone-cut {time.strftime('%H:%M:%S')}] {message}", file=sys.stderr, flush=True)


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


class Psql:
    """Runs statements with `psql`, one session per call."""

    def __init__(self, args, env):
        self.args = args
        self.env = env

    def run(self, sql):
        result = subprocess.run(
            ["psql", "-X", "-q", "-t", "-A", "-v", "ON_ERROR_STOP=1", *self.args, "-c", sql],
            capture_output=True,
            text=True,
            env=self.env,
        )
        if result.returncode != 0:
            raise RuntimeError(f"`{sql}` failed: {result.stderr.strip()}")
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
        ["-h", args.rw_host, "-p", str(args.rw_port), "-U", args.rw_user, "-d", args.rw_database],
        env,
    )


class State:
    def __init__(self, path):
        self.path = path
        self.data = {}
        if path and os.path.exists(path):
            with open(path) as f:
                self.data = json.load(f)

    def save(self):
        if self.path:
            tmp = self.path + ".tmp"
            with open(tmp, "w") as f:
                json.dump(self.data, f, indent=2)
            os.replace(tmp, self.path)

    def require(self, key):
        if key not in self.data:
            raise RuntimeError(f"`{key}` missing from the state file {self.path}: run `freeze` first")
        return self.data[key]


def run_risectl(args, *command):
    result = subprocess.run(
        [*args.risectl.split(), *command], capture_output=True, text=True
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"risectl {' '.join(command)} failed: {(result.stderr or result.stdout).strip()[-2000:]}"
        )
    return result.stdout


def protect_backup(args, data):
    holder = args.clone_name or f"clone-of-backup-{data['backup_id']}"
    run_risectl(args, "meta", "protect-meta-snapshot", "--snapshot-id", str(data["backup_id"]),
                "--holder", holder)
    data["protection"] = {"holder": holder, "released": False}
    log(f"backup {data['backup_id']} protected against deletion for {holder}")


def release(args, rw, state):
    data = state.data
    protection = data.get("protection")
    if not protection:
        log("the backup of this cut is not protected: nothing to release")
        return
    if not args.risectl:
        raise RuntimeError("release needs --risectl")
    out = run_risectl(args, "meta", "release-meta-snapshot", "--snapshot-id",
                      str(data["backup_id"]), "--holder", protection["holder"])
    log(out.strip())
    protection["released"] = True
    state.save()


def wait_until(what, timeout, interval, check):
    deadline = time.monotonic() + timeout
    while True:
        done, detail = check()
        if done:
            return
        if time.monotonic() > deadline:
            raise RuntimeError(f"timeout after {timeout}s waiting for {what}: {detail}")
        time.sleep(interval)


def sink_id(rw, name):
    schema, rel = split_name(name)
    value = rw.value(
        "SELECT s.id FROM rw_catalog.rw_sinks s JOIN rw_catalog.rw_schemas n ON s.schema_id = n.id "
        f"WHERE s.name = {quote_literal(rel)} AND n.name = {quote_literal(schema)}"
    )
    if value is None:
        raise RuntimeError(f"sink {name} not found")
    return int(value)


def source_id(rw, name):
    schema, rel = split_name(name)
    value = rw.value(
        "SELECT s.id FROM rw_catalog.rw_sources s JOIN rw_catalog.rw_schemas n ON s.schema_id = n.id "
        f"WHERE s.name = {quote_literal(rel)} AND n.name = {quote_literal(schema)} "
        "AND lower(s.connector) = 'postgres-cdc' AND s.is_shared"
    )
    if value is None:
        raise RuntimeError(f"shared postgres-cdc source {name} not found")
    return int(value)


def sink_pause_status(rw, sinks):
    ids = ",".join(str(s["id"]) for s in sinks)
    rows = rw.run(
        "SELECT sink_id, coalesce(decoupled::varchar, 'unknown'), actor_count, "
        "reported_actor_count, paused_actor_count, idle_actor_count, quiesced, rate_limit_expired "
        f"FROM rw_catalog.rw_sink_pause_status WHERE sink_id IN ({ids})"
    )
    status = {}
    for row in rows:
        sid, decoupled, actors, reported, paused, idle, quiesced, expired = row.split("|")
        status[int(sid)] = {
            "decoupled": decoupled,
            "actors": int(actors),
            "reported": int(reported),
            "paused": int(paused),
            "idle": int(idle),
            "quiesced": quiesced == "t",
            "expired": expired == "t",
        }
    return status


def check_not_expired(rw, data):
    """Fails when a pause or a fence of the cut passed its deadline: the meta node resumed the
    sink or lifted the fence, so the state of RisingWave may no longer be at the cut."""
    expired = []
    sinks = data.get("paused_sinks", [])
    if sinks:
        status = sink_pause_status(rw, sinks)
        expired += [f"sink {s['name']}" for s in sinks if status.get(s["id"], {}).get("expired")]
    sources = data.get("sources", [])
    if sources:
        ids = ",".join(str(s["id"]) for s in sources)
        rows = rw.run(
            "SELECT source_id FROM rw_catalog.rw_cdc_fence_status "
            f"WHERE source_id IN ({ids}) AND expired_fence_lsn IS NOT NULL"
        )
        names = {s["id"]: s["name"] for s in sources}
        expired += [f"source {names[int(r)]}" for r in rows]
    if expired:
        raise RuntimeError(
            f"the deadline of the cut ({data.get('deadline')}) passed, the meta node resumed: "
            f"{', '.join(expired)}. The cut is invalid: thaw and start again."
        )


def deadline_clause(data):
    """The `UNTIL` clause of the pause of a sink, empty without a deadline."""
    return f" UNTIL {quote_literal(data['deadline'])}" if data.get("deadline") else ""


def fence_options(data, lsn):
    """The options of `ALTER SOURCE ... CONNECTOR WITH` that fence a source at `lsn`."""
    options = f"cdc.fence.lsn = {quote_literal(lsn)}"
    if data.get("deadline"):
        options += f", cdc.fence.deadline = {quote_literal(data['deadline'])}"
    return options


def find_start_offset(value):
    """The `start_offset` of a split encoded in the state table of a source."""
    if isinstance(value, dict):
        if isinstance(value.get("start_offset"), str):
            return value["start_offset"]
        for inner in value.values():
            found = find_start_offset(inner)
            if found is not None:
                return found
    return None


def committed_lsn_commit(rw, source):
    """The `lsn_commit` of the committed offset of a shared CDC source, `None` before any."""
    table = rw.run(
        "SELECT schema_name || '|' || name FROM rw_catalog.rw_internal_table_info "
        f"WHERE job_id = {source['id']} AND job_type = 'source'"
    )
    if len(table) != 1:
        raise RuntimeError(f"expect one state table for source {source['name']}, found {table}")
    schema, name = table[0].split("|", 1)
    rows = rw.run(f"SELECT offset_info::varchar FROM {quote_ident(schema)}.{quote_ident(name)}")
    lsns = []
    for row in rows:
        start_offset = find_start_offset(json.loads(row))
        if not start_offset:
            continue
        lsn_commit = json.loads(start_offset).get("sourceOffset", {}).get("lsn_commit")
        if lsn_commit is not None:
            lsns.append(int(lsn_commit))
    return max(lsns) if lsns else None


def freeze(args, rw, state):
    data = state.data
    if data.get("phase") not in (None, "thawed"):
        raise RuntimeError(f"the state file is in phase {data['phase']}: run `thaw` first")
    if data.get("protection") and not data["protection"].get("released"):
        raise RuntimeError(
            f"the state file records backup {data['backup_id']}, still protected for "
            f"{data['protection']['holder']}: use another state file for another clone, or run "
            "`release` if that clone is gone"
        )
    sinks = [{"name": n, "id": sink_id(rw, n)} for n in args.sinks]
    sources = [{"name": n, "id": source_id(rw, n)} for n in args.sources]
    if not sources:
        raise RuntimeError("no CDC source given")

    # Every sink must be able to keep its pending output while paused.
    if sinks:
        status = sink_pause_status(rw, sinks)
        for sink in sinks:
            s = status.get(sink["id"])
            if s is None:
                raise RuntimeError(f"sink {sink['name']} cannot be paused (sink into table?)")
            if s["decoupled"] != "true":
                raise RuntimeError(
                    f"sink {sink['name']} is not decoupled (decoupled = {s['decoupled']}): "
                    "paused, it would block its upstream and the checkpoints"
                )
    for sink in sinks:
        value = rw.value(
            "SELECT rate_limit FROM rw_catalog.rw_rate_limit "
            f"WHERE table_id = {sink['id']} AND node_name = 'SINK' LIMIT 1"
        )
        sink["previous_rate_limit"] = None if value is None else int(value)

    data.clear()
    data.update({"phase": "freezing", "paused_sinks": sinks, "sources": sources})
    if args.deadline_seconds:
        # The clock of this host: the deadline must leave a margin for the clock difference
        # with the meta node, which compares it with its own clock.
        deadline = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(
            seconds=args.deadline_seconds
        )
        data["deadline"] = deadline.strftime("%Y-%m-%d %H:%M:%S+00:00")
    state.save()

    for sink in sinks:
        log(f"pausing sink {sink['name']}")
        rw.run(f"ALTER SINK {qualified(sink['name'])} SET SINK_RATE_LIMIT = 0{deadline_clause(data)}")
    if sinks:

        def quiesced():
            status = sink_pause_status(rw, sinks)
            pending = {
                s["name"]: status.get(s["id"])
                for s in sinks
                if not status.get(s["id"], {}).get("quiesced")
            }
            return not pending, pending

        wait_until("the sinks to be quiesced", args.sink_timeout, 0.5, quiesced)
        log("every sink is quiesced")

    for source in sources:
        log(f"holding source {source['name']}")
        rw.run(
            f"ALTER SOURCE {qualified(source['name'])} "
            f"CONNECTOR WITH ({fence_options(data, HOLD_LSN)})"
        )
    data["phase"] = "frozen"
    state.save()
    log("frozen: create the slot now, its LSN is the cut")


def fence(args, rw, state):
    data = state.data
    if data.get("phase") not in ("frozen", "fencing"):
        raise RuntimeError(f"the state file is in phase {data.get('phase')}: run `freeze` first")
    cut = parse_lsn(args.lsn)
    check_not_expired(rw, data)
    data["phase"] = "fencing"
    data["cut_lsn"] = format_lsn(cut)
    state.save()
    sources = state.require("sources")
    for source in sources:
        log(f"fencing source {source['name']} at {format_lsn(cut)}")
        rw.run(
            f"ALTER SOURCE {qualified(source['name'])} "
            f"CONNECTOR WITH ({fence_options(data, format_lsn(cut))})"
        )

    def reached():
        check_not_expired(rw, data)
        pending = {}
        for source in sources:
            lsn = committed_lsn_commit(rw, source)
            if lsn is not None and lsn > cut:
                raise RuntimeError(
                    f"source {source['name']} has already consumed changes committed after the "
                    f"cut ({format_lsn(lsn)} > {format_lsn(cut)}): the slot was created before "
                    "the sources were held. Thaw, drop the slot and start again."
                )
            if lsn != cut:
                pending[source["name"]] = None if lsn is None else format_lsn(lsn)
        return not pending, pending

    wait_until("the sources to reach the cut", args.fence_timeout, 1, reached)
    log("every source is at the cut, forcing a checkpoint")
    rw.run("FLUSH")
    # The phase is `fencing`: a protection recorded here is the one of an attempt killed before
    # its end, whose backup no clone can use.
    if data.get("protection") and not data["protection"].get("released"):
        release(args, rw, state)
    data.pop("protection", None)
    backup_id = rw.run("BACKUP")
    if not backup_id:
        raise RuntimeError("BACKUP returned no snapshot id")
    data["backup_id"] = int(backup_id[-1].strip())
    log(f"backup {data['backup_id']} taken")
    state.save()
    if args.allow_unprotected:
        log(f"WARNING: backup {data['backup_id']} is not protected against deletion "
            "(--allow-unprotected): deleting it on production would break the clone")
    else:
        protect_backup(args, data)
        state.save()

    try:
        # Paranoia: nothing moved during the backup.
        done, detail = reached()
        if not done:
            raise RuntimeError(f"a source moved during the backup: {detail}")
        for source in sources:
            source["lsn_commit"] = format_lsn(committed_lsn_commit(rw, source))
        sinks = data.get("paused_sinks", [])
        if sinks:
            status = sink_pause_status(rw, sinks)
            moving = [s["name"] for s in sinks if not status.get(s["id"], {}).get("quiesced")]
            if moving:
                raise RuntimeError(f"sinks no longer quiesced during the backup: {moving}")
        # A pause or a fence that expired before the backup may have let data pass the cut; an
        # expiry is recorded in the catalog before the sink or the source resumes, so checking
        # after the backup covers the whole cut.
        check_not_expired(rw, data)

        data["object_id_floor"] = None
        if args.risectl:
            out = run_risectl(args, "hummock", "next-object-id").split()
            data["object_id_floor"] = int(out[-1])
    except BaseException:
        # No clone will use this backup: leave nothing protected behind, and nothing to restore.
        log(f"the cut is invalid, abandoning backup {data['backup_id']}")
        try:
            release(args, rw, state)
            data.pop("backup_id")
        except RuntimeError as e:
            log(f"could not release the protection of the backup, run `release`: {e}")
        state.save()
        raise
    data["phase"] = "cut"
    state.save()


def thaw(args, rw, state):
    data = state.data
    for source in data.get("sources", []):
        log(f"lifting the fence of source {source['name']}")
        rw.run(f"ALTER SOURCE {qualified(source['name'])} CONNECTOR WITH (cdc.fence.lsn = '')")
    for sink in data.get("paused_sinks", []):
        previous = sink.get("previous_rate_limit")
        value = "DEFAULT" if previous is None else str(previous)
        log(f"resuming sink {sink['name']} (SINK_RATE_LIMIT = {value})")
        rw.run(f"ALTER SINK {qualified(sink['name'])} SET SINK_RATE_LIMIT = {value}")
    data["phase"] = "thawed"
    state.save()


def cut(args, rw, state):
    upstream = Psql([args.create_slot_dsn], dict(os.environ))
    freeze(args, rw, state)
    slot_created = False
    try:
        log(f"creating the slot {args.slot_name}")
        lsn = upstream.value(
            "SELECT lsn FROM pg_catalog.pg_create_logical_replication_slot("
            f"{quote_literal(args.slot_name)}, {quote_literal(args.slot_plugin)})"
        )
        slot_created = True
        state.data["slot"] = {"name": args.slot_name, "lsn": lsn}
        state.save()
        args.lsn = lsn
        fence(args, rw, state)
    except BaseException:
        log("the cut failed, thawing")
        try:
            thaw(args, rw, state)
        finally:
            if slot_created:
                upstream.run(
                    f"SELECT pg_catalog.pg_drop_replication_slot({quote_literal(args.slot_name)})"
                )
        raise
    thaw(args, rw, state)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    parser.add_argument("command", choices=["freeze", "fence", "thaw", "cut", "release"])
    parser.add_argument("--state", required=True, help="state file (JSON), kept between the steps")
    parser.add_argument("--sinks", default="", help="comma separated sinks to pause")
    parser.add_argument("--sources", default="", help="comma separated Postgres CDC sources")
    parser.add_argument("--lsn", help="the cut (fence): LSN returned by the creation of the slot")
    parser.add_argument("--create-slot-dsn", help="cut: libpq connection string of the upstream")
    parser.add_argument("--slot-name", default="clone_feed")
    parser.add_argument("--slot-plugin", default="pgoutput")
    parser.add_argument("--risectl", help="command of risectl, e.g. 'risingwave risectl', "
                        "to record the object id floor and protect the backup (needs RW_META_ADDR)")
    parser.add_argument("--allow-unprotected", action="store_true",
                        help="fence, cut: do not protect the backup against deletion")
    parser.add_argument("--clone-name", default="",
                        help="holder of the protection of the backup: the name of the clone "
                        "(default clone-of-backup-<id>)")
    parser.add_argument("--sink-timeout", type=int, default=120)
    parser.add_argument("--fence-timeout", type=int, default=300)
    parser.add_argument("--deadline-seconds", type=int, default=0,
                        help="freeze: the meta node resumes the sinks and lifts the fences by "
                        "itself this many seconds after the start of the freeze (0: never)")
    parser.add_argument("--rw-host", default=os.environ.get("RISEDEV_RW_FRONTEND_LISTEN_ADDRESS", "localhost"))
    parser.add_argument("--rw-port", default=os.environ.get("RISEDEV_RW_FRONTEND_PORT", "4566"))
    parser.add_argument("--rw-user", default="root")
    parser.add_argument("--rw-password", default="")
    parser.add_argument("--rw-database", default="dev")
    args = parser.parse_args()
    args.sinks = [s for s in args.sinks.split(",") if s]
    args.sources = [s for s in args.sources.split(",") if s]
    # Before production is held.
    if args.command in ("fence", "cut") and not args.risectl and not args.allow_unprotected:
        parser.error(f"{args.command} needs --risectl to protect the backup against deletion "
                     "(or --allow-unprotected)")

    rw = risingwave(args)
    state = State(args.state)
    try:
        if args.command == "freeze":
            freeze(args, rw, state)
        elif args.command == "fence":
            if not args.lsn:
                parser.error("fence needs --lsn")
            fence(args, rw, state)
        elif args.command == "thaw":
            thaw(args, rw, state)
        elif args.command == "release":
            release(args, rw, state)
        else:
            if not args.create_slot_dsn:
                parser.error("cut needs --create-slot-dsn")
            cut(args, rw, state)
    except RuntimeError as e:
        log(f"FAILED: {e}")
        print(json.dumps(state.data, indent=2))
        return 1
    print(json.dumps(state.data, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
