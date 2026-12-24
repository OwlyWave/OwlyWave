#!/usr/bin/env python3
"""A read-only Confluent schema registry for clone_schema_registry_e2e.sh.

serve <port> <schemas.json> <user> <password> <request log>
    The schemas are read again at each request: {"<subject>": [{"id": 1, "schema": {...}}, ...]}.
    Each request is logged as `<method> <path> <status>`. Any method but GET is refused.
encode <schema id> <id> <name> [<extra>]
    A record {id int, name string[, extra ["null", "string"]]} in the wire format, in hexadecimal.
count
    Reads records `<key hex> <value hex>` from the standard input, and prints one line per distinct
    record, sorted: `<count> <schema id of the key>,<id>=<schema id of the value>,<id>,<name>`. The key
    is {id ["null", "int"]}, the value {id ["null", "int"], name ["null", "string"]}.
"""

import base64
import json
import struct
import sys
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote


def serve(port, schemas, user, password, log):
    expected = "Basic " + base64.b64encode(f"{user}:{password}".encode()).decode()

    class Handler(BaseHTTPRequestHandler):
        def answer(self):
            if self.command != "GET":
                return 405, {"error_code": 405, "message": "read-only registry"}
            if self.headers.get("Authorization") != expected:
                return 401, {"error_code": 401, "message": "unauthorized"}
            with open(schemas) as f:
                subjects = json.load(f)
            path = [unquote(p) for p in self.path.strip("/").split("/")]
            if path == ["config"]:
                return 200, {"compatibilityLevel": "BACKWARD"}
            if path[:2] == ["schemas", "ids"]:
                for versions in subjects.values():
                    for v in versions:
                        if str(v["id"]) == path[2]:
                            return 200, {"schema": json.dumps(v["schema"])}
            if len(path) == 4 and path[0] == "subjects" and path[1] in subjects:
                versions = subjects[path[1]]
                number = len(versions) if path[3] == "latest" else int(path[3])
                if 1 <= number <= len(versions):
                    v = versions[number - 1]
                    return 200, {"subject": path[1], "version": number, "id": v["id"],
                                 "schema": json.dumps(v["schema"])}
            return 404, {"error_code": 40401, "message": "not found"}

        def handle_any(self):
            status, body = self.answer()
            with open(log, "a") as f:
                f.write(f"{self.command} {self.path} {status}\n")
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = do_HEAD = handle_any

        def log_message(self, *args):
            pass

    ThreadingHTTPServer(("127.0.0.1", int(port)), Handler).serve_forever()


def varint(n):
    n = n * 2 if n >= 0 else -n * 2 - 1
    out = b""
    while n > 127:
        out += bytes([n & 127 | 128])
        n >>= 7
    return out + bytes([n])


def string(s):
    return varint(len(s.encode())) + s.encode()


def encode(schema_id, key, name, extra=None):
    data = b"\0" + struct.pack(">i", int(schema_id)) + varint(int(key)) + string(name)
    if extra is not None:
        data += varint(1) + string(extra)
    print(data.hex())


def decode(text, with_name):
    data = bytes.fromhex(text)
    position = 5

    def read():
        nonlocal position
        n = shift = 0
        while True:
            byte = data[position]
            position += 1
            n |= (byte & 127) << shift
            shift += 7
            if byte < 128:
                return n >> 1 if n % 2 == 0 else -(n >> 1) - 1

    key = read() if read() else None
    fields = [struct.unpack(">i", data[1:5])[0], key]
    if with_name:
        name = None
        if read():
            length = read()
            name = data[position:position + length].decode()
            position += length
        fields.append(name)
    if data[0] != 0 or position != len(data):
        raise ValueError(f"not a record of the expected schema: {text}")
    return ",".join(map(str, fields))


def count():
    records = Counter()
    for line in sys.stdin:
        key, value = line.split()
        records[f"{decode(key, False)}={decode(value, True)}"] += 1
    for record, n in sorted(records.items()):
        print(n, record)


if __name__ == "__main__":
    {"serve": serve, "encode": encode, "count": count}[sys.argv[1]](*sys.argv[2:])
