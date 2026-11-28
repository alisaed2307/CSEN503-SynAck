"""Group chat and direct rooms. Owner: Member 1.

A room is a list of members. A message is stored once (reliability.py) and fanned out
to each member through that member's own connection: await_messages joins on the
members table, so each user's poll or RLP pusher only ever sees their own rooms.
Membership is checked again on every send, on both protocols (403 / NAK 403).
"""
import secrets

from errors import RequestError

MAX_MEMBERS = 20


class RoomsMixin:
    """Handler methods for POST /api/rooms and the room list in GET /api/state."""

    def create_room(self, db, user, data):
        participants = data.get("users")
        title = data.get("title", "")
        if (not isinstance(participants, list) or not 1 <= len(participants) <= MAX_MEMBERS
                or not all(isinstance(name, str) for name in participants)
                or not isinstance(title, str) or len(title) > 80):
            raise RequestError("Choose 1–20 usernames and a title up to 80 characters.")
        names = sorted(set(participants) | {user})
        if len(names) < 2:
            raise RequestError("Choose at least one other user.")
        if any(not db.execute("SELECT 1 FROM users WHERE name=?", (name,)).fetchone() for name in names):
            raise RequestError("One or more usernames do not exist.")
        if len(names) > 2 and not title.strip():
            raise RequestError("Enter a group name.")
        # A direct chat between the same two people always gets the same ID, so it is reused.
        room = ("dm:" + ":".join(names)) if len(names) == 2 else "group:" + secrets.token_hex(12)
        with self.server.changed:
            db.execute("INSERT OR IGNORE INTO rooms VALUES (?,?)", (room, title.strip() if len(names) > 2 else ""))
            db.executemany("INSERT OR IGNORE INTO members VALUES (?,?)", [(room, name) for name in names])
            db.commit()
        self.reply({"room": room})

    def list_rooms(self, db, user):
        """Every room this user belongs to, each with its sorted member list."""
        rooms = db.execute(
            "SELECT r.* FROM rooms r JOIN members m ON r.id=m.room WHERE m.user=?", (user,)
        ).fetchall()
        result = []
        for row in rooms:
            room = dict(row)
            names = db.execute("SELECT user FROM members WHERE room=? ORDER BY user", (row["id"],))
            room["users"] = [name[0] for name in names]
            result.append(room)
        return result
