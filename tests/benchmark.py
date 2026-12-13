"""Integration checks + benchmark for both protocols (RLP and long polling), using a temporary database.

Run:  python tests/benchmark.py --samples 30 --output tests/results.json

For each protocol and for direct (2 members) and group (4 members) rooms it measures:
  * latency     time from issuing a send until the message is in every member's log,
                sender included (that is when the sender's own UI shows it)
  * wire bytes  application-layer bytes in + out per message, headers and framing
                included (TCP/IP/Wi-Fi headers are below this and not counted)
  * tcp/msg     new TCP connections opened per message
"""
import argparse
import base64
import http.client
import json
import os
import socket
import statistics
import sys
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "server"))  # the modules under test
import rlp
import ws
from server import Relay

HOST = "127.0.0.1"


@contextmanager
def running(database):
    with Relay((HOST, 0), database) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.stop_waiters()
            server.shutdown()
            thread.join()


class Client:
    """An HTTP client session (cookie) that can also open an RLP WebSocket."""

    def __init__(self, port, name, register=True):
        self.port = port
        self.name = name
        self.cookie = ""
        self.call("register" if register else "login", {"name": name, "password": "relay-test-password"})

    def request(self, path, data=None):
        connection = http.client.HTTPConnection(HOST, self.port, timeout=20)
        headers = {"Cookie": self.cookie}
        if data is None:
            connection.request("GET", "/api/" + path, headers=headers)
        else:
            headers["Content-Type"] = "application/json"
            body = json.dumps(data)
            connection.request("POST", "/api/" + path, body, headers)
        return connection, connection.getresponse()

    def call(self, path, data=None, expected=200):
        connection, response = self.request(path, data)
        try:
            result = json.load(response)
            assert response.status == expected, (path, response.status, result)
            cookie = response.getheader("Set-Cookie")
            if cookie:
                self.cookie = cookie.split(";")[0]
            return result
        finally:
            connection.close()

    def poll(self, cursor):
        connection, response = self.request(f"poll?after={cursor}")
        try:
            assert response.status == 200
            return json.loads(response.read())["messages"]
        finally:
            response.close()
            connection.close()

    def socket(self, after=0):
        return RLPClient(self.port, self.cookie, after)


class RLPClient:
    """A minimal WebSocket client (handshake + masked frames) speaking RLP/1."""

    def __init__(self, port, cookie, after=0):
        self.sock = socket.create_connection((HOST, port), timeout=20)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)  # browsers do this too
        key = base64.b64encode(os.urandom(16)).decode()
        self.sock.sendall((
            f"GET /api/ws HTTP/1.1\r\nHost: {HOST}:{port}\r\nUpgrade: websocket\r\n"
            f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n"
            f"Cookie: {cookie}\r\n\r\n").encode())
        self.stream = self.sock.makefile("rb")
        status = self.stream.readline()
        assert status.startswith(b"HTTP/1.1 101"), status
        headers = {}
        while (line := self.stream.readline()) not in (b"\r\n", b""):
            name, _, value = line.decode().partition(":")
            headers[name.strip().lower()] = value.strip()
        assert headers["sec-websocket-accept"] == ws.accept_key(key)
        self.conn = ws.Connection(self.stream, self.sock.sendall, is_client=True)
        self.backlog = []  # MSG frames read while waiting for an ACK
        self.conn.send_text(rlp.encode("HELLO", rlp.VERSION, after))
        command, args, _ = rlp.parse(self.conn.receive_text())
        assert command == "READY", command

    def send(self, room, body, nonce=None):
        """Send and return the ACKed id. MSG frames that arrive first are kept for next()."""
        nonce = nonce or uuid.uuid4().hex
        self.conn.send_text(rlp.encode("SEND", room, nonce, body=body))
        while True:
            command, args, frame_body = self.read()
            if command == "ACK" and args[0] == nonce:
                return int(args[1])
            if command == "NAK" and args[0] == nonce:
                raise PermissionError(int(args[1]))
            if command == "MSG":
                self.backlog.append((args, frame_body))

    def read(self):
        while True:
            command, args, body = rlp.parse(self.conn.receive_text())
            if command == "PING":
                self.conn.send_text(rlp.encode("PONG", args[0]))
                continue
            return command, args, body

    def next_message(self):
        """Return the next MSG as a dict like the HTTP protocols produce."""
        if self.backlog:
            args, body = self.backlog.pop(0)
        else:
            while True:
                command, args, body = self.read()
                if command == "MSG":
                    break
        return {"id": int(args[0]), "room": args[1], "sender": args[2], "created": int(args[3]), "body": body}

    def close(self):
        self.conn.close()
        self.sock.close()


def http_send(client, room, text, nonce=None):
    payload = {"room": room, "nonce": nonce or uuid.uuid4().hex, "body": text}
    return client.call("messages", payload)["accepted"]


def integration_checks(server, users):
    """Functional checks the demo depends on. Raises AssertionError on any failure."""
    alice, bob, carol, dave = users
    dm = alice.call("rooms", {"users": ["bob"]})["room"]
    nonce = uuid.uuid4().hex
    # Same nonce retried over HTTP and over RLP -> stored once.
    first = http_send(alice, dm, "hello from offline demo", nonce)
    assert http_send(alice, dm, "hello from offline demo", nonce) == first
    sock = alice.socket(after=first)
    assert sock.send(dm, "hello from offline demo", nonce) == first
    # Offline replay: bob was never connected and catches up on both protocols.
    assert bob.call("poll?after=0")["messages"][0]["id"] == first
    bob_sock = bob.socket(after=0)
    assert bob_sock.next_message()["id"] == first
    # Membership is enforced on every protocol.
    carol.call("messages", {"room": dm, "nonce": uuid.uuid4().hex, "body": "forbidden"}, expected=403)
    carol_sock = carol.socket()
    try:
        carol_sock.send(dm, "forbidden")
        raise AssertionError("RLP accepted a message from a non-member")
    except PermissionError as exc:
        assert exc.args[0] == 403
    carol_sock.close()
    # A reply over RLP is pushed live to an open socket and visible to polling.
    second = bob_sock.send(dm, "reply")
    assert sock.next_message()["id"] == second
    assert [row["id"] for row in alice.call("poll?after=0")["messages"]] == [first, second]
    assert Client(server.server_port, "bob", register=False).call("poll?after=0")["next"] == second
    sock.close()
    bob_sock.close()
    return first, second


def measure(server, users, room, mode, samples, cursor, pool):
    """Send `samples` messages from users[0] into `room`; every user in `users` must receive each."""
    sender = users[0]
    timings, wire, tcp = [], 0, 0
    sockets = []
    if mode == "socket":
        sockets = [user.socket(after=cursor) for user in users]
    stats = server.stats
    try:
        for _ in range(samples):
            futures = []
            before = (stats.bytes_in + stats.bytes_out, stats.tcp_total)  # before polls, so their requests count
            if mode == "poll":
                futures = [pool.submit(user.poll, cursor) for user in users]
                deadline = time.monotonic() + 2
                while server.polls < len(users) and time.monotonic() < deadline:
                    time.sleep(0.001)  # wait until every poll is parked on the server
                assert server.polls == len(users)
            started = time.perf_counter()
            if mode == "socket":
                accepted = sockets[0].send(room, PAYLOAD)
                rows = [s.next_message() for s in sockets]
            else:
                accepted = http_send(sender, room, PAYLOAD)
                rows = [future.result()[0] for future in futures]
            timings.append((time.perf_counter() - started) * 1000)
            time.sleep(0.005)  # let the server finish counting the last bytes it wrote
            wire += stats.bytes_in + stats.bytes_out - before[0]
            tcp += stats.tcp_total - before[1]
            assert all(row["id"] == accepted and row["body"] == PAYLOAD for row in rows)
            cursor = accepted
    finally:
        for s in sockets:
            s.close()
    ordered = sorted(timings)
    return cursor, {
        "median_ms": round(statistics.median(timings), 3),
        "p95_ms": round(ordered[(95 * len(ordered) + 99) // 100 - 1], 3),
        "wire_bytes_per_message": round(wire / samples, 1),
        "new_tcp_connections_per_message": round(tcp / samples, 2),
    }


PAYLOAD = "CSEN503 message " + "x" * 48  # 64 ASCII bytes


def verify_and_measure(server, samples):
    port = server.server_port
    users = [Client(port, name) for name in ("alice", "bob", "carol", "dave")]
    first, cursor = integration_checks(server, users)
    alice = users[0]
    dm = alice.call("rooms", {"users": ["bob"]})["room"]
    group = alice.call("rooms", {"users": ["bob", "carol", "dave"], "title": "Networks"})["room"]
    results = {}
    with ThreadPoolExecutor(max_workers=4) as pool:
        for label, room, members in (("direct", dm, users[:2]), ("group", group, users)):
            for mode, name in (("socket", "rlp"), ("poll", "poll")):
                cursor, results[f"{name}_{label}"] = measure(server, members, room, mode, samples, cursor, pool)
    assert server.total == 2 + 4 * samples, server.total
    return results, first


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--samples", type=int, default=30)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.samples < 1:
        parser.error("--samples must be positive")
    with tempfile.TemporaryDirectory() as directory:
        database = Path(directory) / "test.sqlite3"
        with running(database) as server:
            results, first = verify_and_measure(server, args.samples)
        with running(database) as server:  # history survives a restart
            bob = Client(server.server_port, "bob", register=False)
            assert bob.call("poll?after=0")["messages"][0]["id"] == first
    document = {"environment": "four logical clients on loopback (no Wi-Fi)",
                "samples_per_condition": args.samples,
                "payload_bytes": len(PAYLOAD),
                "latency": "send issued -> message in every member's log, sender included",
                "results": results, "integration_checks": "passed"}
    output = json.dumps(document, indent=2)
    if args.output:
        args.output.write_text(output + "\n", encoding="utf-8")
    print(output)
