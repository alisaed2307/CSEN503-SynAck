"""RLP/1 — the Relay Line Protocol, Relay's custom application-layer protocol.

Every RLP message is exactly one WebSocket text message (see ws.py). It has a header
line of space-separated tokens and, for commands that carry chat text, a body:

    <COMMAND> <arg> <arg> ... [<body-bytes>]\n<body>

The body length is declared in UTF-8 bytes and checked on receipt, so a truncated or
corrupted message is detected instead of shown. Tokens never contain spaces or
newlines; the body may contain anything.

Client -> server
    HELLO RLP/1 <last_id>                     open the session and resume after last_id
    SEND <room> <nonce> <bytes>\n<body>       post a message (nonce makes retries safe)
    PONG <token>                              answer to a server PING

Server -> client
    READY RLP/1 <user> <last_id>              session accepted; backlog follows
    MSG <id> <room> <sender> <created> <bytes>\n<body>
    ACK <nonce> <id>                          SEND committed to the database as message id
    NAK <nonce> <status> <reason text>        SEND refused permanently (do not retry)
    PING <token>                              liveness check; token is echoed back
    ERR <status> <reason text>                fatal error; the server then closes
"""
import re

VERSION = "RLP/1"
TOKEN = re.compile(r"[\x21-\x7e]{1,80}")  # printable ASCII, no spaces
NONCE = re.compile(r"[a-zA-Z0-9-]{16,80}")


class ProtocolError(ValueError):
    """The message does not follow RLP/1. The connection is closed with ERR 400."""


def _token(value):
    value = str(value)
    if not TOKEN.fullmatch(value):
        raise ProtocolError(f"invalid token {value!r}")
    return value


def _number(text):
    if not text.isdigit() or len(text) > 18:
        raise ProtocolError(f"expected a non-negative integer, got {text!r}")
    return int(text)


def encode(command, *args, body=None):
    """Build an RLP message. When body is given its UTF-8 length is appended to the header."""
    tokens = [command, *(_token(arg) for arg in args)]
    if body is None:
        return " ".join(tokens)
    return " ".join(tokens + [str(len(body.encode("utf-8")))]) + "\n" + body


def encode_reason(command, *args, reason):
    """Header whose last field is free text (NAK and ERR). Newlines are flattened."""
    return " ".join([command, *(_token(arg) for arg in args), " ".join(reason.split())])


def parse(text):
    """Split an RLP message into (command, args, body). Validates the declared body length."""
    header, newline, body = text.partition("\n")
    parts = header.split(" ")
    command = parts[0]
    spec = GRAMMAR.get(command)
    if spec is None:
        raise ProtocolError(f"unknown command {command!r}")
    count, has_body = spec
    args = parts[1:]
    if command in ("NAK", "ERR"):
        fixed = count - 1
        args = args[:fixed] + [" ".join(args[fixed:])]
    if len(args) != count + (1 if has_body else 0):
        raise ProtocolError(f"{command} expects {count} fields")
    if has_body:
        if not newline:
            raise ProtocolError(f"{command} is missing its body")
        declared = _number(args.pop())
        if declared != len(body.encode("utf-8")):
            raise ProtocolError(f"{command} body length mismatch")
    elif newline:
        raise ProtocolError(f"{command} does not take a body")
    return command, args, (body if has_body else None)


def parse_client(text):
    """Parse and type-check a client -> server message."""
    command, args, body = parse(text)
    if command == "HELLO":
        if args[0] != VERSION:
            raise ProtocolError(f"unsupported version {args[0]!r}")
        return command, {"after": _number(args[1])}
    if command == "SEND":
        room, nonce = args
        if not NONCE.fullmatch(nonce):
            raise ProtocolError("nonce must be 16-80 letters, digits or dashes")
        return command, {"room": room, "nonce": nonce, "body": body}
    if command == "PONG":
        return command, {"token": args[0]}
    raise ProtocolError(f"{command} is a server message")


# command -> (number of header fields before the optional length, carries a body?)
GRAMMAR = {
    "HELLO": (2, False),
    "SEND": (2, True),
    "PONG": (1, False),
    "READY": (3, False),
    "MSG": (4, True),
    "ACK": (2, False),
    "NAK": (3, False),
    "PING": (1, False),
    "ERR": (2, False),
}
