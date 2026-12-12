"""Reliability: no loss, no duplication, strict order. Owner: Member 4.

Both protocols store and read messages only through this file:
  * store_message   idempotent per (sender, nonce); the ID is returned only after COMMIT,
                    so an ACK or {"accepted": id} always means "saved on disk".
  * await_messages  cursor replay: "everything after ID N for this user", waiting for
                    new rows when there are none. Live delivery and offline catch-up use
                    this same query, so there is no live queue that can race the backlog.
"""
import re
import sqlite3
import time
from contextlib import closing

from errors import RequestError

SCHEMA = """
CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY, salt TEXT, password TEXT);
CREATE TABLE IF NOT EXISTS rooms(id TEXT PRIMARY KEY, title TEXT);
CREATE TABLE IF NOT EXISTS members(room TEXT, user TEXT, PRIMARY KEY(room,user));
CREATE TABLE IF NOT EXISTS messages(
 id INTEGER PRIMARY KEY AUTOINCREMENT, room TEXT, sender TEXT, nonce TEXT,
 body TEXT, created INTEGER, UNIQUE(sender,nonce)
);
CREATE INDEX IF NOT EXISTS message_room ON messages(room,id);
CREATE INDEX IF NOT EXISTS member_user ON members(user,room);
"""


def open_database(path):
    """Create the tables once at startup. WAL lets readers run while one writer commits."""
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(SCHEMA)


class ReliabilityMixin:
    """Handler methods shared by both protocols (mixed into server.Handler)."""

    def store_message(self, db, user, room, nonce, body):
        """Shared by both protocols. Returns the message ID; idempotent per (sender, nonce).

        The global lock is held across INSERT + COMMIT so IDs become visible strictly in
        order: a reader that has seen ID N can never later miss an ID below N.
        """
        if (not isinstance(room, str) or len(room) > 80 or not isinstance(nonce, str)
                or not re.fullmatch(r"[a-zA-Z0-9-]{16,80}", nonce)
                or not isinstance(body, str) or not body.strip() or len(body) > 2000):
            raise RequestError("Expected a room, a stable nonce and 1–2000 characters.")
        try:
            body.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise RequestError("Message must contain valid Unicode.") from exc
        with self.server.changed:
            if not db.execute("SELECT 1 FROM members WHERE room=? AND user=?", (room, user)).fetchone():
                raise RequestError("This conversation is unavailable.", 403)
            cursor = db.execute(
                "INSERT INTO messages(room,sender,nonce,body,created) VALUES (?,?,?,?,?) "
                "ON CONFLICT(sender,nonce) DO NOTHING",
                (room, user, nonce, body, int(time.time() * 1000)),
            )
            row = db.execute("SELECT * FROM messages WHERE sender=? AND nonce=?", (user, nonce)).fetchone()
            if row["room"] != room or row["body"] != body:
                raise RequestError("Message ID already belongs to another message.", 409)
            db.commit()
            if cursor.rowcount:  # 0 means this was a retry of an already stored message
                self.server.total += 1
                self.server.stats.add("msg")
                self.server.changed.notify_all()
        return row["id"]

    def await_messages(self, db, user, token, after, seconds, alive=None):
        """Return this user's messages with id > after, waiting up to `seconds` for one to exist.

        This single query serves live delivery and catch-up for every protocol, so there
        is no separate live queue that could race with the backlog.
        """
        deadline = time.monotonic() + seconds
        with self.server.changed:
            while (not self.server.stopping and token in self.server.sessions
                   and (alive is None or alive())):
                rows = db.execute(
                    "SELECT x.id,x.room,x.sender,x.body,x.created FROM messages x "
                    "JOIN members m ON m.room=x.room AND m.user=? WHERE x.id>? ORDER BY x.id LIMIT 100",
                    (user, after),
                ).fetchall()
                remaining = deadline - time.monotonic()
                if rows or remaining <= 0:
                    return [dict(row) for row in rows]
                self.server.changed.wait(remaining)  # releases the lock; store_message wakes us
        return []
