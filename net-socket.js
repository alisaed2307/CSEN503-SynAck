"use strict";
// ---------- WebSocket connection lifecycle (client side) ----------  Owner: Member 1
// Opens the socket, notices when it dies, and reconnects. What travels inside the
// socket (RLP/1 frames) is handled in net-rlp.js.

let socket = null, socketReady = false, lastHeard = 0, watchdog, controller;

function closeSocket() {
  clearInterval(watchdog);
  socketReady = false;
  if (socket) { socket.onclose = socket.onmessage = socket.onerror = null; socket.close(); socket = null; }
  rejectPendingAcks();
}

function openSocket(generation) {
  const scheme = location.protocol === "https:" ? "wss://" : "ws://";
  const ws = new WebSocket(scheme + location.host + "/api/ws");
  socket = ws;
  const reconnect = async () => {
    if (generation !== state.generation) return;
    closeSocket();
    status("Reconnecting…", "down");
    await retryDelay();
    if (generation === state.generation) connect();
  };
  ws.onopen = () => { lastHeard = Date.now(); sayHello(ws); };
  ws.onmessage = (event) => {
    if (generation !== state.generation) return;
    lastHeard = Date.now();
    wire("in", event.data, event.data.startsWith("PING"));
    handleFrame(ws, event.data, generation, reconnect);
  };
  ws.onclose = reconnect;
  // The server PINGs every 10 s. Hearing nothing for 25 s means the link is dead
  // (e.g. Wi-Fi dropped without a TCP FIN), so reconnect instead of waiting for TCP.
  watchdog = setInterval(() => { if (Date.now() - lastHeard > 25000) reconnect(); }, 5000);
}

// Stop whichever transport is running. Bumping `generation` makes old loops and
// callbacks notice they are stale and quit.
function stopTransport() {
  state.generation++;
  controller?.abort();
  closeSocket();
}

// Start the transport the user picked: the RLP WebSocket or long polling.
function connect() {
  stopTransport();
  if (!state.user) return;
  const generation = state.generation;
  status("Connecting…", "busy");
  if (state.mode === "socket") {
    openSocket(generation);
  } else {
    controller = new AbortController();
    poll(generation, controller.signal);
  }
}
