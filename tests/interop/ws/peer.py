#!/usr/bin/env python3
"""Loopback WebSocket peer and independent control for the interop suite.

Actor: the Lean `WebSocketStd` client driven by `Check.lean`, and an independent Python
`websockets` client in `client` mode. Boundary: 127.0.0.1 only, with no public network.

`server` serves the echo, fragmentation, ping, client-close and server-close cases. It records
facts that only the server can observe into the append-only record file named on the command
line: `PONG` once a pong waiter completes, and `client-close|<code>|<reason>` after the peer's
close frame arrives. `run.sh` asserts those records.

`client` is the direct control: it connects to `/ws` and checks the text echo without the Lean
client or the nginx proxy in the path.
"""

import asyncio
import sys

from websockets.asyncio.client import connect
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

RECORD_PATH = None


def record(line):
    """Append one observation for the runner to assert. Never used for a pass decision."""
    assert RECORD_PATH is not None
    with open(RECORD_PATH, "a", encoding="utf-8") as handle:
        handle.write(line + "\n")


async def echo(connection):
    async for message in connection:
        await connection.send(message)


async def fragmented(connection):
    # An iterable of text fragments yields one fragmented text message on the wire.
    await connection.send(["interop ", "fragmented ", "text"])
    async for _ in connection:
        pass


async def ping_observed(connection):
    pong_waiter = await connection.ping(b"interop-ping")
    await asyncio.wait_for(pong_waiter, 10)
    record("PONG")
    await connection.send("ping-ok")
    async for _ in connection:
        pass


async def client_close(connection):
    try:
        async for _ in connection:
            pass
    except ConnectionClosed as closed:
        received = closed.rcvd
        if received is None:
            record("client-close|none|")
        else:
            code = "none" if received.code is None else str(received.code)
            record(f"client-close|{code}|{received.reason or ''}")


async def server_close(connection):
    await connection.close(4001, "server goodbye")


async def handler(connection):
    path = connection.request.path.split("?", 1)[0]
    if path in ("/echo", "/ws"):
        await echo(connection)
    elif path == "/fragmented":
        await fragmented(connection)
    elif path == "/ping":
        await ping_observed(connection)
    elif path == "/client-close":
        await client_close(connection)
    elif path == "/server-close":
        await server_close(connection)
    else:
        await connection.close(4004, "unknown path")


async def run_server(port):
    async with serve(handler, "127.0.0.1", port):
        await asyncio.Future()


async def run_client(port):
    uri = f"ws://127.0.0.1:{port}/ws"
    try:
        async with connect(uri, open_timeout=10, close_timeout=10) as connection:
            await connection.send("python control text")
            reply = await asyncio.wait_for(connection.recv(), 10)
    except Exception as error:  # noqa: BLE001 - the control reports the exact failure
        print(f"FAIL: python control text echo: {error}")
        return 1
    if reply != "python control text":
        print(f"FAIL: python control text echo: expected 'python control text', got {reply!r}")
        return 1
    print("PASS: python control text echo against the direct Python server")
    return 0


def main(argv):
    global RECORD_PATH
    if len(argv) == 3 and argv[0] == "server":
        RECORD_PATH = argv[2]
        try:
            asyncio.run(run_server(int(argv[1])))
        except KeyboardInterrupt:
            pass
        return 0
    if len(argv) == 2 and argv[0] == "client":
        return asyncio.run(run_client(int(argv[1])))
    print("FAIL usage: peer.py server <port> <record> | peer.py client <port>")
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
