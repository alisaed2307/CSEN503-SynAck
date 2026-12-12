"""Real-time server metrics and presence. Owner: Member 4.

  * Counted        wraps each socket file and counts application-layer bytes in and out
  * Stats          thread-safe counters and rolling per-second rates
  * CountingMixin  counts open and total TCP connections (mixed into server.Handler)
  * snapshot()     the JSON behind GET /api/metrics
  * presence()     who is online now: an open RLP socket, or a recent long poll
  * lan_addresses / print_stats   console helpers for the demo laptop
"""
import socket
import threading
import time
from collections import deque

WINDOW = 10       # seconds covered by the rolling rate metrics
POLL_ONLINE = 11  # presence: a polling user counts as online this long after their last request (POLL_HOLD + 3 s slack)


class Counted:
    """Wraps a socket file and reports every byte read or written to the server's stats.

    These are application-layer bytes (HTTP headers, bodies, WebSocket frames). TCP/IP
    and Wi-Fi headers are added below this point and are not included.
    """

    def __init__(self, inner, record):
        self._inner = inner
        self._record = record

    def read(self, size=-1):
        data = self._inner.read(size)
        self._record(len(data or b""))
        return data

    def readline(self, limit=-1):
        data = self._inner.readline(limit)
        self._record(len(data))
        return data

    def write(self, data):
        self._record(len(data))
        return self._inner.write(data)

    def __getattr__(self, name):
        return getattr(self._inner, name)


class Stats:
    """Thread-safe counters behind /api/metrics. Uses its own lock to avoid slowing chat."""

    def __init__(self):
        self.lock = threading.Lock()
        self.tcp_open = 0
        self.tcp_total = 0
        self.bytes_in = 0
        self.bytes_out = 0
        self.events = {"in": deque(), "out": deque(), "msg": deque()}
        self.rtts = {}  # WebSocket connection id -> last measured round-trip time (ms)
        self.link_users = {}  # WebSocket connection id -> username (for per-user RTT in presence)

    def add(self, kind, amount=1):
        if not amount:
            return
        with self.lock:
            if kind == "in":
                self.bytes_in += amount
            elif kind == "out":
                self.bytes_out += amount
            self.events[kind].append((time.monotonic(), amount))

    def rate(self, kind):
        """Average per second over the last WINDOW seconds. Call with the lock held."""
        events = self.events[kind]
        cutoff = time.monotonic() - WINDOW
        while events and events[0][0] < cutoff:
            events.popleft()
        return sum(amount for _, amount in events) / WINDOW


class CountingMixin:
    """Counts every TCP connection and wraps its streams so bytes are measured."""

    def setup(self):
        super().setup()
        stats = self.server.stats
        self.rfile = Counted(self.rfile, lambda n: stats.add("in", n))
        self.wfile = Counted(self.wfile, lambda n: stats.add("out", n))
        with stats.lock:
            stats.tcp_open += 1
            stats.tcp_total += 1

    def finish(self):
        try:
            super().finish()
        finally:
            with self.server.stats.lock:
                self.server.stats.tcp_open -= 1


def presence(server):
    """Who is connected now: open RLP socket, or a long poll within POLL_ONLINE seconds."""
    now = time.monotonic()
    with server.changed:
        live = {user for user, count in server.live.items() if count > 0}
        polling = {user for user, when in server.seen.items() if now - when < POLL_ONLINE}
    with server.stats.lock:
        rtt = {}
        for link, user in server.stats.link_users.items():
            if link in server.stats.rtts:
                rtt[user] = round(server.stats.rtts[link], 1)
    return [{"user": user, "via": "rlp" if user in live else "poll", "rtt_ms": rtt.get(user)}
            for user in sorted(live | polling)]


def snapshot(server):
    """Everything GET /api/metrics reports."""
    with server.changed:
        delivery = {"websockets": server.sockets,
                    "pending_polls": server.polls, "accepted": server.total}
    stats = server.stats
    with stats.lock:
        rtts = list(stats.rtts.values())
        return {
            **delivery,
            "tcp_connections_open": stats.tcp_open,
            "tcp_connections_total": stats.tcp_total,
            "messages_per_second": stats.rate("msg"),
            "bytes_in_per_second": round(stats.rate("in"), 1),
            "bytes_out_per_second": round(stats.rate("out"), 1),
            "bytes_in_total": stats.bytes_in,
            "bytes_out_total": stats.bytes_out,
            "websocket_rtt_ms": round(sum(rtts) / len(rtts), 1) if rtts else None,
        }


def lan_addresses():
    """The laptop's IPv4 addresses on the local network, so the console can tell phones where to go.

    Connecting a UDP socket sends no packets; it only asks the OS which local address
    (which network interface) it would route through. The hostname lookup adds any
    other adapters. Loopback (127.x) is skipped because phones cannot reach it.
    """
    found = []
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(("10.255.255.255", 1))
            found.append(probe.getsockname()[0])
    except OSError:
        pass
    try:
        found += socket.gethostbyname_ex(socket.gethostname())[2]
    except OSError:
        pass
    return [ip for ip in dict.fromkeys(found) if not ip.startswith("127.")]


def print_stats(server, every):
    """Optional console dashboard for the demo laptop (python server.py --stats 5)."""
    while True:
        time.sleep(every)
        m = server.metrics()
        rtt = f"{m['websocket_rtt_ms']} ms" if m["websocket_rtt_ms"] is not None else "-"
        print(f"[metrics] tcp {m['tcp_connections_open']} open/{m['tcp_connections_total']} total | "
              f"ws {m['websockets']} polls {m['pending_polls']} | "
              f"{m['messages_per_second']:.1f} msg/s | in {m['bytes_in_per_second']:.0f} B/s "
              f"out {m['bytes_out_per_second']:.0f} B/s | ws rtt {rtt}", flush=True)
