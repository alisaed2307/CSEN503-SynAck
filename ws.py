"""Minimal RFC 6455 WebSocket framing, written with the standard library only.

Relay implements WebSockets itself instead of importing a library so the team can
explain every byte on the wire. The custom chat protocol (see rlp.py) travels inside
the text frames built here.

Frame layout (RFC 6455 section 5.2):

    byte 0: FIN (1 bit) | RSV1-3 (3 bits, must be 0) | opcode (4 bits)
    byte 1: MASK (1 bit) | payload length (7 bits)
            126 -> the real length follows as a 16-bit big-endian integer
            127 -> the real length follows as a 64-bit big-endian integer
    then:   4-byte masking key (only when MASK = 1)
    then:   payload (XORed with the masking key when masked)

Browsers must mask every frame they send; servers must never mask.
"""
import base64
import hashlib
import os
import socket
import struct

# Constant from RFC 6455 section 1.3, appended to the client's key in the handshake.
GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

CONTINUATION, TEXT, BINARY, CLOSE, PING, PONG = 0x0, 0x1, 0x2, 0x8, 0x9, 0xA

# Close codes used by Relay (RFC 6455 section 7.4.1).
NORMAL, PROTOCOL_ERROR, UNSUPPORTED, BAD_DATA, TOO_BIG = 1000, 1002, 1003, 1007, 1009

MAX_MESSAGE = 24576  # same 24 KB ceiling as the HTTP bodies


class Closed(Exception):
    """The peer closed the connection or broke the framing rules."""

    def __init__(self, code=NORMAL, reason=""):
        super().__init__(reason or str(code))
        self.code = code
        self.reason = reason


def accept_key(client_key):
    """Sec-WebSocket-Accept = base64(SHA-1(client key + GUID)). Proves the server speaks WebSocket."""
    digest = hashlib.sha1((client_key + GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def valid_client_key(key):
    """The client key must be 16 random bytes, base64-encoded (24 characters)."""
    try:
        return len(base64.b64decode(key, validate=True)) == 16
    except (ValueError, TypeError):
        return False


class HandshakeError(Exception):
    """The HTTP request cannot be upgraded; `status` is the HTTP status to answer with."""

    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


def upgrade(headers, wfile, connection, idle_limit):
    """Switch one HTTP request's TCP connection to WebSocket (RFC 6455 section 4.2).

    Checks the client's Upgrade request, answers "101 Switching Protocols" with the
    Sec-WebSocket-Accept proof, and tunes the socket for small, frequent frames.
    """
    key = headers.get("Sec-WebSocket-Key", "")
    if (headers.get("Upgrade", "").lower() != "websocket"
            or "upgrade" not in headers.get("Connection", "").lower()
            or not valid_client_key(key)):
        raise HandshakeError("Expected a WebSocket upgrade request.", 400)
    if headers.get("Sec-WebSocket-Version") != "13":
        raise HandshakeError("Only WebSocket version 13 is supported.", 426)

    # The handshake: HTTP/1.1 101 switches this TCP connection from HTTP to WebSocket.
    wfile.write((
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept_key(key)}\r\n\r\n"
    ).encode("ascii"))
    connection.settimeout(idle_limit)
    # Disable Nagle's algorithm. RLP sends small frames back to back (ACK then MSG);
    # with Nagle on, TCP holds the second frame until the first is ACKed, and the
    # peer's delayed-ACK timer turns that into ~40 ms of extra latency per message.
    connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def encode_frame(opcode, payload=b"", mask=False):
    """Build one complete (FIN = 1) frame. Clients pass mask=True, the server never does."""
    header = bytearray([0x80 | opcode])
    mask_bit = 0x80 if mask else 0
    size = len(payload)
    if size < 126:
        header.append(mask_bit | size)
    elif size < 1 << 16:
        header.append(mask_bit | 126)
        header += struct.pack("!H", size)
    else:
        header.append(mask_bit | 127)
        header += struct.pack("!Q", size)
    if mask:
        key = os.urandom(4)
        header += key
        payload = bytes(byte ^ key[i % 4] for i, byte in enumerate(payload))
    return bytes(header) + payload


def _read_exact(stream, size):
    data = stream.read(size)
    if data is None or len(data) < size:
        raise Closed(reason="connection dropped mid-frame")
    return data


def read_frame(stream, expect_masked=True):
    """Read one frame and return (fin, opcode, payload). Enforces the RFC's framing rules."""
    first, second = _read_exact(stream, 2)
    fin = bool(first & 0x80)
    if first & 0x70:
        raise Closed(PROTOCOL_ERROR, "reserved bits set")
    opcode = first & 0x0F
    masked = bool(second & 0x80)
    if masked != expect_masked:
        raise Closed(PROTOCOL_ERROR, "wrong masking")
    size = second & 0x7F
    if size == 126:
        size = struct.unpack("!H", _read_exact(stream, 2))[0]
    elif size == 127:
        size = struct.unpack("!Q", _read_exact(stream, 8))[0]
    if opcode >= CLOSE and (size > 125 or not fin):
        raise Closed(PROTOCOL_ERROR, "bad control frame")
    if size > MAX_MESSAGE:
        raise Closed(TOO_BIG, "message too large")
    key = _read_exact(stream, 4) if masked else None
    payload = _read_exact(stream, size)
    if key:
        payload = bytes(byte ^ key[i % 4] for i, byte in enumerate(payload))
    return fin, opcode, payload


class Connection:
    """One open WebSocket. Reassembles fragmented messages and answers control frames.

    `send_raw` must be thread-safe; the server passes a function that holds a lock,
    because a reader thread (sending ACKs) and a pusher thread (sending MSGs) share
    one socket.
    """

    def __init__(self, stream, send_raw, is_client=False):
        self.stream = stream
        self.send_raw = send_raw
        self.is_client = is_client

    def send_text(self, text):
        self.send_raw(encode_frame(TEXT, text.encode("utf-8"), mask=self.is_client))

    def close(self, code=NORMAL, reason=""):
        payload = struct.pack("!H", code) + reason.encode("utf-8")[:120]
        try:
            self.send_raw(encode_frame(CLOSE, payload, mask=self.is_client))
        except OSError:
            pass  # the socket is already gone; nothing more to tell the peer

    def receive_text(self):
        """Block until one complete text message arrives and return it as a str."""
        parts, kind, total = [], None, 0
        while True:
            fin, opcode, payload = read_frame(self.stream, expect_masked=not self.is_client)
            if opcode == PING:
                self.send_raw(encode_frame(PONG, payload, mask=self.is_client))
                continue
            if opcode == PONG:
                continue
            if opcode == CLOSE:
                code = struct.unpack("!H", payload[:2])[0] if len(payload) >= 2 else NORMAL
                self.close(code)  # echo the close, as the RFC requires
                raise Closed(code, "peer closed")
            if opcode == CONTINUATION:
                if kind is None:
                    raise Closed(PROTOCOL_ERROR, "continuation without a start frame")
            elif kind is not None:
                raise Closed(PROTOCOL_ERROR, "new message inside a fragmented one")
            else:
                kind = opcode
            total += len(payload)
            if total > MAX_MESSAGE:
                raise Closed(TOO_BIG, "message too large")
            parts.append(payload)
            if fin:
                break
        if kind != TEXT:
            raise Closed(UNSUPPORTED, "Relay only accepts text frames")
        try:
            return b"".join(parts).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise Closed(BAD_DATA, "text frame is not valid UTF-8") from exc
