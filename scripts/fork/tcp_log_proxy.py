#!/usr/bin/env python3
"""Forwards TCP connections and logs each of them: shows whether anything still connects to a server.

tcp_log_proxy.py <port> <target port> <log>
    Listens on localhost:<port>, forwards to localhost:<target port>, and appends `<unix time> <name>`
    to the log at each connection, even if the target is down.
"""

import asyncio
import sys
import time


async def copy(reader, writer):
    try:
        while data := await reader.read(65536):
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()


async def main(port, target, log):
    async def handle(reader, writer):
        with open(log, "a") as f:
            f.write(f"{time.time():.3f} connection\n")
        try:
            target_reader, target_writer = await asyncio.open_connection("127.0.0.1", target)
        except OSError:
            writer.close()
            return
        await asyncio.gather(copy(reader, target_writer), copy(target_reader, writer))

    server = await asyncio.start_server(handle, "127.0.0.1", port)
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]))
