"use strict";
// ---------- RLP/1, our custom protocol (client side) ----------  Owner: Member 2
// One message per WebSocket text frame: "<COMMAND> <fields...> [<body-bytes>]\n<body>".
// The grammar is documented in rlp.py. The socket itself is opened in net-socket.js.

const RLP_FIELDS = { READY: [3, false], MSG: [4, true], ACK: [2, false], NAK: [3, false], PING: [1, false], ERR: [2, false] };
const encoder = new TextEncoder();
const utf8Length = (text) => encoder.encode(text).length;
const awaitingAck = new Map(); // nonce -> { resolve, reject, timer }

function rlpEncode(command, args, body) {
  const header = [command, ...args];
  if (body === undefined) return header.join(" ");
  return [...header, utf8Length(body)].join(" ") + "\n" + body;
}

function rlpParse(text) {
  const split = text.indexOf("\n");
  const header = split < 0 ? text : text.slice(0, split);
  const body = split < 0 ? undefined : text.slice(split + 1);
  let [command, ...args] = header.split(" ");
  const spec = RLP_FIELDS[command];
  if (!spec) throw new Error("Unknown RLP command " + command);
  const [count, hasBody] = spec;
  if (command === "NAK" || command === "ERR") args = [...args.slice(0, count - 1), args.slice(count - 1).join(" ")];
  if (args.length !== count + (hasBody ? 1 : 0)) throw new Error("Malformed " + command);
  if (hasBody) {
    // Encapsulation check: the declared length must match the body we actually received.
    if (body === undefined || Number(args.pop()) !== utf8Length(body)) throw new Error(command + " length mismatch");
  }
  return { command, args, body };
}

function sendFrame(ws, text) {
  ws.send(text);
  wire("out", text, text.startsWith("PONG"));
}

// First frame on a new socket: our version and the last message ID we already have,
// so the server replays only what we missed.
function sayHello(ws) { sendFrame(ws, rlpEncode("HELLO", ["RLP/1", state.cursor])); }

// Handle one frame from the server. `reconnect` is called if the frame is malformed.
function handleFrame(ws, text, generation, reconnect) {
  let frame;
  try { frame = rlpParse(text); } catch (err) { error(err); reconnect(); return; }
  const { command, args, body } = frame;
  if (command === "READY") {
    socketReady = true;
    status("Live · RLP", "live");
    setTimeout(() => { if (generation === state.generation) state.live = true; }, 400);
    flush();
  } else if (command === "MSG") {
    const [id, room, sender, created] = args;
    receive({ id: Number(id), room, sender, created: Number(created), body }, text, "rlp");
  } else if (command === "ACK" || command === "NAK") {
    const waiter = awaitingAck.get(args[0]);
    if (!waiter) return;
    awaitingAck.delete(args[0]);
    clearTimeout(waiter.timer);
    if (command === "ACK") waiter.resolve({ id: Number(args[1]), frame: text });
    else waiter.reject(Object.assign(new Error(args[2]), { status: Number(args[1]) }));
  } else if (command === "PING") {
    sendFrame(ws, rlpEncode("PONG", [args[0]]));
  } else if (command === "ERR") {
    if (args[0] === "401") { endSession(); return; }
    error(new Error(args[1]));
  }
}

// SEND one message and resolve with { id, frame } when its ACK arrives.
function socketSend(message) {
  return new Promise((resolve, reject) => {
    if (!socket || !socketReady) { reject(new Error("Not connected")); return; }
    // No ACK within 8 s: treat it as a network failure. The message stays queued and is
    // retried with the same nonce, which the server deduplicates.
    const timer = setTimeout(() => { awaitingAck.delete(message.nonce); reject(new Error("ACK timeout")); }, 8000);
    awaitingAck.set(message.nonce, { resolve, reject, timer });
    const frame = rlpEncode("SEND", [message.room, message.nonce], message.body);
    track(message, frame, "socket");
    sendFrame(socket, frame);
  });
}

// The socket closed: every SEND still waiting for an ACK fails (and stays in the outbox).
function rejectPendingAcks() {
  for (const { reject, timer } of awaitingAck.values()) { clearTimeout(timer); reject(new Error("Connection closed")); }
  awaitingAck.clear();
}
