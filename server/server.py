"""SynAck's server entry point. Run with Python 3.10 or newer; standard library only.

One ThreadingHTTPServer on one TCP port serves two application-layer protocols:
  * RLP/1 over WebSocket  (GET /api/ws, custom protocol)
  * JSON long polling     (GET /api/poll + POST /api/messages, over plain HTTP)
Both read and write the same SQLite message log, so clients on different
protocols can talk to each other.

This file (Member 3) is the HTTP core: routing, accounts and sessions, and long
polling. The Handler class combines every member's part:

    ws.py, rooms.py                WebSocket framing + upgrade, group chat    Member 1
    rlp.py, rlp_session.py         RLP/1 grammar and session                  Member 2
    server.py, errors.py           HTTP, accounts, long polling               Member 3
    reliability.py, metrics.py     storage, no loss/duplication, metrics      Member 4
"""
import argparse
import hashlib
import hmac
import json
import re
import secrets
import sqlite3
import sys
import threading
import time
from contextlib import closing
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import metrics
from errors import RequestError
from metrics import CountingMixin
from reliability import ReliabilityMixin, open_database
from rlp_session import RLPSessionMixin
from rooms import RoomsMixin

ROOT = Path(__file__).resolve().parent         # the server/ folder
CLIENT = ROOT.parent / "client"                # the web pages the phones load
POLL_HOLD = 8  # seconds a long poll waits for a message before answering empty
STATIC = {  # URL path -> (file, content type)
    "/": ("index.html", "text/html"),
    "/style.css": ("style.css", "text/css"),
    "/app.js": ("app.js", "text/javascript"),
    "/net-http.js": ("net-http.js", "text/javascript"),
    "/net-rlp.js": ("net-rlp.js", "text/javascript"),
    "/net-socket.js": ("net-socket.js", "text/javascript"),
    "/net-reliability.js": ("net-reliability.js", "text/javascript"),
}


def password_hash(password, salt):
    return hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), 240_000).hex()


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


class Relay(ThreadingHTTPServer):
    daemon_threads = False
    # On Windows, SO_REUSEADDR lets a second server bind the same port, and the OS
    # then hands new connections to either one. Turn it off there so a second copy
    # fails with "address already in use" instead of silently splitting traffic.
    allow_reuse_address = sys.platform != "win32"

    def __init__(self, address, database):
        self.database = database
        self.changed = threading.Condition()  # guards sessions + message writes; wakes waiting readers
        self.sessions = {}
        self.stopping = False
        self.polls = 0
        self.sockets = 0
        self.total = 0
        self.live = {}  # username -> number of open RLP WebSockets
        self.seen = {}  # username -> monotonic time of the last long-poll request
        self.stats = metrics.Stats()
        open_database(database)
        super().__init__(address, Handler)

    def stop_waiters(self):
        with self.changed:
            self.stopping = True
            self.changed.notify_all()

    def presence(self):
        return metrics.presence(self)

    def metrics(self):
        return metrics.snapshot(self)


class Handler(CountingMixin, RoomsMixin, ReliabilityMixin, RLPSessionMixin, BaseHTTPRequestHandler):
    # BaseHTTPRequestHandler defaults to HTTP/1.0: every response closes its TCP
    # connection. RLP keeps one connection open; every poll and send opens a new one.

    def setup(self):
        super().setup()
        self.connection.settimeout(25)

    def log_message(self, *args):
        pass

    def reply(self, value, status=200, cookie=None):
        self.raw(encode(value), "application/json; charset=utf-8", status, cookie)

    def raw(self, body, kind, status=200, cookie=None):
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        if cookie is not None:
            self.send_header("Set-Cookie", cookie)
        self.end_headers()
        self.wfile.write(body)

    def identity(self):
        cookie = SimpleCookie(self.headers.get("Cookie", "")).get("relay")
        token = cookie.value if cookie else ""
        with self.server.changed:
            user = self.server.sessions.get(token)
        if not user:
            raise RequestError("Sign in first.", 401)
        return user, token

    def check_origin(self):
        """Reject requests a page on another site triggered (CSRF / cross-site WebSocket)."""
        origin = self.headers.get("Origin")
        if origin and origin != "http://" + self.headers.get("Host", ""):
            raise RequestError("Origin mismatch.", 403)

    def read_body(self):
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= 24576:
                raise ValueError()
            body = self.rfile.read(size)
            payload = json.loads(body)
            if not isinstance(payload, dict):
                raise ValueError()
            return payload
        except (ValueError, RecursionError) as exc:
            raise RequestError("Invalid JSON body (limit 24 KB).") from exc

    def do_GET(self):
        self.dispatch(False)

    def do_POST(self):
        self.dispatch(True)

    def dispatch(self, post):
        try:
            url = urlsplit(self.path)
            if not post and url.path in STATIC:
                file, kind = STATIC[url.path]
                self.raw((CLIENT / file).read_bytes(), kind + "; charset=utf-8")
                return
            if post or url.path == "/api/ws":
                self.check_origin()
            with closing(sqlite3.connect(self.server.database)) as db:
                db.row_factory = sqlite3.Row
                if post:
                    self.write_route(db, url.path, self.read_body())
                else:
                    self.read_route(db, url.path, parse_qs(url.query))
        except RequestError as exc:
            self.reply({"error": str(exc)}, exc.status)
        except (ConnectionError, TimeoutError):
            pass  # this client's socket died; only this handler thread ends

    # ---------- POST routes ----------

    def write_route(self, db, path, data):
        if path in ("/api/register", "/api/login"):
            self.sign_in(db, path, data)
            return
        user, token = self.identity()
        if path == "/api/logout":
            with self.server.changed:
                self.server.sessions.pop(token, None)
                self.server.seen.pop(user, None)
                self.server.changed.notify_all()
            self.reply({}, cookie="relay=; Path=/; Max-Age=0; HttpOnly; SameSite=Strict")
        elif path == "/api/rooms":
            self.create_room(db, user, data)
        elif path == "/api/messages":
            room, nonce, body = (data.get(key) for key in ("room", "nonce", "body"))
            self.reply({"accepted": self.store_message(db, user, room, nonce, body)})
        else:
            raise RequestError("Unknown route.", 404)

    def sign_in(self, db, path, data):
        """Registration and login: salted PBKDF2 hashes, then a random session cookie."""
        name = data.get("name")
        password = data.get("password")
        if not isinstance(name, str) or not re.fullmatch(r"[a-z0-9_]{2,24}", name):
            raise RequestError("Use 2–24 lowercase letters, digits or underscores.")
        if not isinstance(password, str) or not 8 <= len(password) <= 128:
            raise RequestError("Use a password of 8–128 characters.")
        if path == "/api/register":
            salt = secrets.token_hex(16)
            try:
                db.execute("INSERT INTO users VALUES (?,?,?)", (name, salt, password_hash(password, salt)))
                db.commit()
            except sqlite3.IntegrityError as exc:
                raise RequestError("Username already exists.", 409) from exc
        else:
            row = db.execute("SELECT * FROM users WHERE name=?", (name,)).fetchone()
            if row is None or not hmac.compare_digest(row["password"], password_hash(password, row["salt"])):
                raise RequestError("Incorrect username or password.", 401)
        token = secrets.token_urlsafe(32)
        with self.server.changed:
            self.server.sessions[token] = name
        self.reply({"user": name}, cookie=f"relay={token}; Path=/; HttpOnly; SameSite=Strict")

    # ---------- GET routes ----------

    def read_route(self, db, path, query):
        if path == "/api/presence":  # public, so the sign-in screen can show who is on the LAN
            self.reply({"online": self.server.presence()})
            return
        user, token = self.identity()
        if path == "/api/state":
            self.reply({"user": user, "rooms": self.list_rooms(db, user)})
        elif path == "/api/metrics":
            self.reply(self.server.metrics())
        elif path == "/api/ws":
            self.websocket(db, user, token)
        elif path == "/api/poll":
            self.long_poll(db, user, token, query)
        else:
            raise RequestError("Unknown route.", 404)

    def long_poll(self, db, user, token, query):
        """GET /api/poll?after=N: hold the request until a message after N exists (or POLL_HOLD s)."""
        try:
            after = int(query.get("after", ["0"])[0])
            if not 0 <= after < 2**63:
                raise ValueError()
        except ValueError as exc:
            raise RequestError("Invalid message cursor.") from exc
        with self.server.changed:
            self.server.polls += 1
            self.server.seen[user] = time.monotonic()
        try:
            rows = self.await_messages(db, user, token, after, POLL_HOLD)
            self.reply({"messages": rows, "next": rows[-1]["id"] if rows else after})
        finally:
            with self.server.changed:
                self.server.polls -= 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the SynAck chat server.")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--db", default=str(ROOT / "relay.sqlite3"))
    parser.add_argument("--stats", type=float, default=0, metavar="SECONDS",
                        help="print a metrics line to the console every SECONDS (0 = off)")
    options = parser.parse_args()
    with Relay((options.host, options.port), options.db) as server:
        port = server.server_port
        print(f"SynAck listening on {options.host}:{port}", flush=True)
        hosts = metrics.lan_addresses() if options.host == "0.0.0.0" else [options.host]
        print(f"  On this laptop:  http://localhost:{port}", flush=True)
        for ip in hosts:
            print(f"  On the phones:   http://{ip}:{port}", flush=True)
        if not hosts:
            print("  No network address found. Is the laptop connected to the Wi-Fi?", flush=True)
        if options.stats > 0:
            threading.Thread(target=metrics.print_stats, args=(server, options.stats), daemon=True).start()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            server.stop_waiters()
