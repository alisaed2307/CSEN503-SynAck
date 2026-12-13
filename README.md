# SynAck

SynAck is a CSEN 503 real-time messaging project. A Python server on a laptop serves a mobile web client, and four phones on the same Wi-Fi exchange direct and group messages. It uses two application-layer protocols:

| Protocol | Kind | Transport |
|---|---|---|
| **RLP/1 (Relay Line Protocol)** | custom-designed by the team; push over one persistent connection | WebSocket (implemented from RFC 6455 in `ws.py`) over TCP |
| **JSON long polling** | standard request/response; pull, one HTTP request per batch | HTTP over TCP |

Server, client and benchmark use only the Python standard library.

## Run on the demo laptop

1. Install Python 3.10 or later. From the project's top folder run `python server/server.py --stats 5` (or `py server/server.py --stats 5` on Windows). `--stats` prints a metrics line to the console every 5 seconds.
2. The server prints the addresses to open, for example `On the phones: http://192.168.1.4:8000`. Open that address on each phone on the same Wi-Fi, and `http://localhost:8000` on the laptop. (It finds the address by asking the OS which interface it would route through; `ipconfig` shows the same IPv4 address.)
3. If the phones cannot reach the laptop, check the IP, the port, the firewall rule (Windows may block Python on networks marked "Public"), and whether the access point isolates wireless clients from each other. Test on the actual demo Wi-Fi early. Use disposable demo passwords, because traffic is cleartext HTTP.
4. Register four accounts (**Create account** on the sign-in screen). Tap **+** and enter one username for a direct chat, or two or more usernames and a group name for a group. You can also tap a person in the online row above the chat list.
5. Choose the protocol in the **Network** tab (**Live (RLP)** or **Polling**). Tap any message to see its journey and raw frames. Clients on different protocols can message each other, because both read and write the same message log.

The database is `server/relay.sqlite3` (`--db PATH` to change it, `--port PORT` if 8000 is busy). Accounts and messages survive restarts, but sessions don't: after a restart, users sign in again.

## RLP/1 — the custom protocol

Each RLP message is one WebSocket text frame. It has a header line of space-separated tokens and, for commands that carry chat text, a body whose length is declared in UTF-8 bytes:

```
<COMMAND> <field> <field> ... [<body-bytes>]\n<body>
```

| Direction | Message | Meaning |
|---|---|---|
| client → server | `HELLO RLP/1 <last_id>` | open the session (version check) and resume after `last_id` |
| client → server | `SEND <room> <nonce> <bytes>\n<body>` | post a message |
| client → server | `PONG <token>` | answer a PING |
| server → client | `READY RLP/1 <user> <last_id>` | session accepted; the backlog follows |
| server → client | `MSG <id> <room> <sender> <created> <bytes>\n<body>` | a chat message (backlog or live) |
| server → client | `ACK <nonce> <id>` | the SEND is committed to the database as message `id` |
| server → client | `NAK <nonce> <status> <reason>` | the SEND is refused permanently (e.g. `403` not a member) |
| server → client | `PING <token>` | liveness check, sent at least every 4 s |
| server → client | `ERR <status> <reason>` | fatal error (bad syntax, signed out, idle); the server then closes |

Example session:

```
C: HELLO RLP/1 41
S: READY RLP/1 alice 41
S: MSG 42 dm:alice:bob bob 1795521362441 5
   hello
C: SEND dm:alice:bob 9f2c0d1e4b7a8c3f 10
   مرحبا
S: ACK 9f2c0d1e4b7a8c3f 43
S: MSG 43 dm:alice:bob alice 1795521363002 10
   مرحبا
S: PING 3fa1c2d4
C: PONG 3fa1c2d4
```

The body `مرحبا` is 5 characters but 10 bytes in UTF-8, so its declared length is 10.

Rules:
- **Encapsulation check.** The receiver compares the declared body length with the bytes it received. A mismatch is a protocol error (`ERR 400`, close code 1002). Unknown commands, wrong field counts, a missing `HELLO` and an unsupported version are rejected the same way.
- **Liveness.** The server PINGs at least every 4 s and measures the round-trip time from the PONG (the `websocket_rtt_ms` metric). A client that sends nothing for 10 s (two or more missed PONGs) is closed with `ERR 408` and drops out of the online list. The browser reconnects if it hears nothing for 10 s. This catches a phone whose Wi-Fi dropped without a TCP FIN (for example airplane mode), which TCP alone would take minutes to notice. Measured on loopback: a silent socket is dropped after 10.0 s, a silent poller after 11.0 s.
- **Reliability.** The same as the other protocols (below). The browser keeps a SEND in its outbox until the ACK arrives. If no ACK arrives within 8 s it retries with the same nonce.

WebSocket framing (`ws.py`): the HTTP `Upgrade` handshake with `Sec-WebSocket-Accept = base64(SHA-1(key + GUID))`, 7/16/64-bit payload lengths, client-to-server masking (enforced), fragmentation, ping/pong/close control frames, UTF-8 validation and a 24 KB limit.

## JSON long-polling protocol

Long polling is a technique that runs on plain HTTP. The protocol is the set of rules SynAck defines on top of it:

| Operation | Request | Reply |
|---|---|---|
| Send | `POST /api/messages` with `{"room","nonce","body"}` | `{"accepted":N}` after the database commit |
| Receive / catch up | `GET /api/poll?after=N` | held up to 8 s; `{"messages":[...],"next":N}` as soon as there is anything after `N`, or an empty batch on timeout |
| Continue | the client immediately polls again from `next` | |
| Error | any request | `{"error":"..."}` with an HTTP error status (400, 401, 403, 409) |

Each delivered message is `{"id","room","sender","body","created"}`, with `created` in Unix milliseconds.

## Additional features and their known limits

| Feature | What it does | Known limits |
|---|---|---|
| **Registration and permanent database** | Accounts (PBKDF2-hashed passwords), rooms and messages are stored in SQLite (`relay.sqlite3`), so history survives a server restart and follows the user to any device. | Sign-in sessions live in memory, so everyone signs in again after a restart. Traffic is plain HTTP, readable by anyone on the same Wi-Fi (use throwaway passwords). The database sits on one laptop with no backup. No password reset or account deletion. |
| **Group chat** | A room with a title and up to 20 other members; every message is delivered to each member on either protocol, with the same no-loss/no-duplicate guarantees as a direct chat. | Members are fixed when the group is created: no adding, removing or leaving later. At most you + 20 others. No group admin and no renaming. |

Messages can span several lines (Enter sends, Shift+Enter adds a line; on phones the send button sends) and hold 1–2000 characters.

## Shared reliability (no loss, no duplication, instant sync)

- **Request deadlines.** Every HTTP request from the browser has a deadline: 15 s for a long poll (the server holds it up to 8 s) and 8 s for everything else. A request stuck on a dead Wi-Fi link is abandoned and retried, so it cannot block the outbox.

- **Idempotent sends.** The browser gives each message a random nonce and keeps it in a localStorage outbox until it's acknowledged. `UNIQUE(sender, nonce)` in SQLite turns a retry into the same message ID, even when the retry goes over the other protocol.
- **Acknowledge after commit.** `ACK` / `accepted` means the message is stored durably, not just that it was received.
- **Cursor replay.** Every message has an increasing ID. On both protocols, a client resumes with "everything after ID N", and live delivery and catch-up use the same query (`await_messages`), so there's no separate live queue that could race with the backlog. The client also drops any ID it has already seen.
- **In-order visibility.** The server holds one lock across INSERT and COMMIT, so IDs become visible strictly in order and a reader can't skip a message that commits late.

## Server metrics

`GET /api/metrics` (shown in the client's Network tab, and in the console with `--stats`):
- open WebSockets and pending polls; open and total TCP connections
- messages per second, bytes in/out per second (10 s rolling window), total bytes
- average WebSocket round-trip time from PING/PONG

## Verify and benchmark

Run `python tests/benchmark.py --samples 30 --output tests/results.json`. It creates a temporary database and four client sessions, and checks:
- one nonce retried over HTTP and over RLP is stored once
- offline replay on both protocols
- membership is enforced on both protocols
- live RLP push and replies
- separate sign-in and history after a restart

It then measures both protocols in a direct room (2 members) and a group room (4 members).

Results from the packaged loopback run (30 samples, 64-byte body):

| Condition | Median ms | p95 ms | Wire bytes / message | New TCP connections / message |
|---|---|---|---|---|
| RLP direct | 1.05 | 1.35 | 382 | 0 |
| Poll direct | 2.55 | 3.24 | 1639 | 3 |
| RLP group | 1.33 | 1.71 | 693 | 0 |
| Poll group | 4.06 | 4.44 | 2808 | 5 |

- **Latency** runs from issuing the send until the message is in every member's log, sender included.
- **Wire bytes** are application-layer bytes in plus out, including HTTP headers and WebSocket framing; TCP/IP and Wi-Fi headers are not included.
- **Why the protocols differ.** RLP reuses one open TCP connection for both directions. With long polling, every send and every member's next poll is a new HTTP request on a new TCP connection, because the server speaks HTTP/1.0, which closes after every response. Each of those also repeats the HTTP headers.
- **Nagle finding.** With Nagle's algorithm on, RLP's back-to-back ACK and MSG frames hit the delayed-ACK timer and took about 43 ms each. Setting `TCP_NODELAY` on the WebSocket socket brought this to under 1 ms.
- Loopback hides Wi-Fi delay. Repeat on the demo network for the report.

## Five-minute demo

| Time | Show |
|---|---|
| 0:00–0:45 | All four phones signed in. Laptop console with `--stats` running. |
| 0:45–1:30 | A direct chat: one phone on Custom protocol (RLP), the other on Long polling. Send and reply. |
| 1:30–2:30 | Turn Wi-Fi off on the recipient and send two messages. Restore Wi-Fi: automatic catch-up, each message shown once. |
| 2:30–3:20 | Create a group with all four accounts. Check that every phone receives the message. |
| 3:20–4:10 | Sign an existing user in on another browser or device and show their saved history. |
| 4:10–5:00 | Explain RLP's framing and the benchmark table. |

## Code map

```
README.md
docs/      Design Report.pdf
server/    the Python server: server.py (entry point) and one module per networking part
client/    the web app the phones load: index.html, style.css, app.js and the four net-*.js files
tests/     benchmark.py (integration checks + benchmark) and results.json (its last packaged run)
```

The networking is split into four equal parts. Each part has a server side (Python, in `server/`) and a client side (JavaScript, in `client/`):

| Member | Part | Server | Client |
|---|---|---|---|
| 1 | WebSocket layer and group chat | `ws.py` (RFC 6455 handshake, upgrade, framing), `rooms.py` | `net-socket.js` (open, watchdog, reconnect) |
| 2 | RLP/1 custom protocol | `rlp.py` (grammar), `rlp_session.py` (HELLO/READY, SEND/ACK/NAK, MSG push, PING/PONG, ERR) | `net-rlp.js` |
| 3 | HTTP, long polling and accounts | `server.py` (routing, sign-in, `GET /api/poll`, entry point), `errors.py` | `net-http.js` (`api()` with deadlines, poll loop) |
| 4 | Reliability and metrics | `reliability.py` (idempotent store, ordering, cursor replay, schema), `metrics.py` (bytes, TCP, rates, RTT, presence) | `net-reliability.js` (outbox, retries, dedup) |

`server.py` combines the parts: its `Handler` class inherits one mixin from each member's file.

- `index.html`, `style.css` and `app.js` are the user interface (SynAck: WhatsApp-style, light and dark themes). `index.html` loads the four `net-*.js` files before `app.js`.
- `GET /api/presence` lists who is online: users with an open RLP socket, or a long poll in the last 11 s (the 8 s hold plus 3 s slack). It is public so the sign-in screen can show who is on the network.
- `benchmark.py` runs the integration checks and the four-condition benchmark. It includes a small stdlib WebSocket and RLP client.
