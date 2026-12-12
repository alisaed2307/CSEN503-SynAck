"""One RLP/1 session over a WebSocket (GET /api/ws). Owner: Member 2.

The message grammar itself is in rlp.py; the WebSocket framing and upgrade are in ws.py.
This file runs the conversation:

    client                      server
    HELLO RLP/1 last_id   ->
                          <-    READY RLP/1 user last_id, then MSG for the backlog
    SEND room nonce n\\nbody ->
                          <-    ACK nonce id   (or NAK nonce status reason)
                          <-    MSG ... (live, as other members post)
                          <-    PING token     (at least every PING_EVERY seconds)
    PONG token            ->    (round-trip time recorded for the metrics)
                          <-    ERR status reason, then close (protocol error)
"""
import secrets
import socket
import sqlite3
import threading
import time
from contextlib import closing

import rlp
import ws
from errors import RequestError

PING_EVERY = 4          # server sends PING at least this often (the client answers with PONG)
SOCKET_IDLE_LIMIT = 10  # close a WebSocket that sends nothing for this long: 2+ PONGs missed = phone gone


class RLPSessionMixin:
    """Handler methods for the RLP/1 protocol (mixed into server.Handler)."""

    def websocket(self, db, user, token):
        """Upgrade this HTTP request to a WebSocket and speak RLP/1 on it.

        Two threads share the socket:
          * this handler thread reads client frames (HELLO, SEND, PONG) and writes ACK/NAK;
          * a pusher thread waits for new messages and writes MSG and PING.
        A lock around every write keeps their frames from interleaving on the wire.
        """
        try:
            ws.upgrade(self.headers, self.wfile, self.connection, SOCKET_IDLE_LIMIT)
        except ws.HandshakeError as exc:
            raise RequestError(str(exc), exc.status) from exc
        self.close_connection = True

        write_lock = threading.Lock()

        def send_raw(frame):
            with write_lock:
                self.wfile.write(frame)

        conn = ws.Connection(self.rfile, send_raw)
        closed = threading.Event()
        link_id = id(self)
        pinged = {}  # PING token -> monotonic send time
        pusher = None
        server = self.server
        with server.changed:
            server.sockets += 1
            server.live[user] = server.live.get(user, 0) + 1
        with server.stats.lock:
            server.stats.link_users[link_id] = user

        def fail(status, reason, code=ws.PROTOCOL_ERROR):
            conn.send_text(rlp.encode_reason("ERR", status, reason=reason))
            conn.close(code, reason)
            closed.set()

        try:
            while not closed.is_set():
                try:
                    text = conn.receive_text()
                except (TimeoutError, socket.timeout):
                    fail(408, "no traffic from client", ws.NORMAL)  # client stopped answering PINGs
                    break
                try:
                    command, fields = rlp.parse_client(text)
                except rlp.ProtocolError as exc:
                    fail(400, str(exc))
                    break
                if command == "HELLO":
                    if pusher:
                        fail(400, "HELLO sent twice")
                        break
                    conn.send_text(rlp.encode("READY", rlp.VERSION, user, fields["after"]))
                    pusher = threading.Thread(
                        target=self.push_loop,
                        args=(conn, user, token, fields["after"], closed, pinged, link_id),
                        daemon=True,
                    )
                    pusher.start()
                elif not pusher:
                    fail(400, "send HELLO first")
                    break
                elif command == "SEND":
                    try:
                        message_id = self.store_message(db, user, fields["room"], fields["nonce"], fields["body"])
                        conn.send_text(rlp.encode("ACK", fields["nonce"], message_id))
                    except RequestError as exc:
                        conn.send_text(rlp.encode_reason("NAK", fields["nonce"], exc.status, reason=str(exc)))
                elif command == "PONG":
                    sent = pinged.pop(fields["token"], None)
                    if sent is not None:
                        with server.stats.lock:
                            server.stats.rtts[link_id] = (time.monotonic() - sent) * 1000
        except ws.Closed as exc:
            if exc.code != ws.NORMAL and exc.reason != "peer closed":
                conn.close(exc.code, exc.reason)
        except OSError:
            pass  # network failure; nothing to send
        finally:
            closed.set()
            with server.changed:
                server.sockets -= 1
                server.live[user] -= 1
                server.changed.notify_all()  # wake the pusher so it notices `closed`
            if pusher:
                pusher.join(timeout=5)
            with server.stats.lock:
                server.stats.rtts.pop(link_id, None)
                server.stats.link_users.pop(link_id, None)

    def push_loop(self, conn, user, token, after, closed, pinged, link_id):
        """Pusher thread: replay the backlog after `after`, then forward new messages live."""
        server = self.server
        next_ping = time.monotonic() + PING_EVERY
        try:
            with closing(sqlite3.connect(server.database)) as db:  # SQLite connections are per-thread
                db.row_factory = sqlite3.Row
                while not closed.is_set():
                    wait = max(0.0, next_ping - time.monotonic())
                    rows = self.await_messages(db, user, token, after, wait, alive=lambda: not closed.is_set())
                    if closed.is_set():
                        return
                    with server.changed:
                        stopping, signed_in = server.stopping, token in server.sessions
                    if stopping:
                        conn.close(1001, "server shutting down")
                        closed.set()
                        return
                    if not signed_in:
                        conn.send_text(rlp.encode_reason("ERR", 401, reason="signed out"))
                        conn.close(ws.NORMAL, "signed out")
                        closed.set()
                        return
                    for row in rows:
                        conn.send_text(rlp.encode("MSG", row["id"], row["room"], row["sender"],
                                                  row["created"], body=row["body"]))
                        after = row["id"]
                    if time.monotonic() >= next_ping:
                        ping_token = secrets.token_hex(4)
                        pinged.clear()  # an unanswered older PING no longer matters
                        pinged[ping_token] = time.monotonic()
                        conn.send_text(rlp.encode("PING", ping_token))
                        next_ping = time.monotonic() + PING_EVERY
        except OSError:
            closed.set()
            try:
                self.connection.shutdown(socket.SHUT_RDWR)  # unblock the reader thread too
            except OSError:
                pass
