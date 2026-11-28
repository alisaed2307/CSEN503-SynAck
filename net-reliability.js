"use strict";
// ---------- Outbox, retries and duplicate filtering (client side) ----------  Owner: Member 4
// No loss: every message waits in localStorage until the server acknowledges it.
// No duplication: each message keeps one random nonce for every retry (the server
// stores a nonce once), and a message ID that was already shown is ignored.

let flushing = false;

function queueKey(user) { return "relay-outbox:" + user; }
function queue(user) { return JSON.parse(localStorage.getItem(queueKey(user)) || "[]"); }
function saveQueue(user, entries) { localStorage.setItem(queueKey(user), JSON.stringify(entries)); renderBanner(); }

// Put a new message in the outbox with a fresh 128-bit nonce. Returns the nonce.
function enqueue(room, body) {
  const nonce = Array.from(crypto.getRandomValues(new Uint8Array(16)), (byte) =>
    byte.toString(16).padStart(2, "0")).join("");
  state.sent.set(nonce, { t0: performance.now(), wall: Date.now(), tries: 0 });
  saveQueue(state.user, [...queue(state.user), { room, nonce, body }]);
  return nonce;
}

// Record one send attempt (for the retry count and the message journey sheet).
function track(message, frame, mode) {
  const sent = state.sent.get(message.nonce) || { t0: performance.now(), wall: Date.now(), tries: 0 };
  sent.tries++;
  sent.frame = frame;
  sent.mode = mode;
  state.sent.set(message.nonce, sent);
}

// Send everything in the outbox, oldest first, over the current protocol.
async function flush() {
  const user = state.user;
  if (!user || flushing || !navigator.onLine) return;
  flushing = true;
  try {
    for (const message of queue(user)) {
      if (state.user !== user) break;
      try {
        let result;
        if (state.mode === "socket") {
          result = await socketSend(message);
        } else {
          const frame = "POST /api/messages\n" + JSON.stringify(message);
          track(message, frame, "poll");
          wire("out", frame);
          const id = (await api("messages", message)).accepted;
          result = { id, frame: "200 " + JSON.stringify({ accepted: id }) };
          wire("in", result.frame);
        }
        saveQueue(user, queue(user).filter((entry) => entry.nonce !== message.nonce));
        acknowledged(message.nonce, result.id, result.frame);
        error(null);
      } catch (err) {
        if ([400, 403, 409].includes(err.status)) {
          saveQueue(user, queue(user).filter((entry) => entry.nonce !== message.nonce));
          renderPending();
          scheduleRooms();
          error(err);
          continue;
        }
        break; // network trouble: the message stays in the outbox and the banner says so
      }
    }
  } finally { flushing = false; }
}

// Every message from either protocol arrives here. Advance the cursor (so a reconnect
// asks only for newer messages) and drop any ID already shown.
function receive(message, raw, via) {
  state.cursor = Math.max(state.cursor, message.id);
  if (state.messages.has(message.id)) return;
  state.messages.set(message.id, message);
  showMessage(message, raw, via);
}
