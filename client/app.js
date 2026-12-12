"use strict";
const byId = (id) => document.getElementById(id);
const state = {
  user: "", rooms: [], room: "", cursor: 0, messages: new Map(), generation: 0,
  mode: localStorage.getItem("relay-mode") === "poll" ? "poll" : "socket",
  unread: new Map(),   // room -> messages from others that arrived while the room was not on screen
  acked: new Map(),    // message id -> nonce of our SEND, once the server has acknowledged it
  sent: new Map(),     // nonce -> { t0, wall, tries, frame, ackT, ackFrame, mode } for the journey sheet
  meta: new Map(),     // message id -> { t, raw, via } recorded when the message reached this device
  live: false,         // false while the backlog replays, so old messages don't count as unread
  connected: false,
  presence: [],
  search: "",
};
let timer, errorTimer;

// Networking lives in net-http.js, net-rlp.js, net-socket.js and net-reliability.js,
// which index.html loads before this file. This file is the user interface.

// ---------- small DOM helpers ----------
function el(tag, cls, text) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  if (text !== undefined) node.textContent = text;
  return node;
}
function icon(name, cls = "") {
  const ns = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(ns, "svg");
  svg.setAttribute("class", "i " + cls);
  const use = document.createElementNS(ns, "use");
  use.setAttribute("href", "#" + name);
  svg.append(use);
  return svg;
}
const TICKS = '<svg class="i" viewBox="0 0 24 24"><path d="M2 12.5l4 4 8.5-10M10.5 15.5l1 1 8.5-10"/></svg>';
function ticks() { const span = el("span", "ticks"); span.innerHTML = TICKS; return span; }
function hue(name) { let h = 0; for (const ch of name) h = (h * 31 + ch.codePointAt(0)) % 360; return h; }
function initials(name, group) {
  const words = name.split(/[^\p{L}\p{N}]+/u).filter(Boolean);
  if (group && words.length > 1) return words.slice(0, 2).map((w) => [...w][0]).join("");
  return [...(words[0] || "?")].slice(0, group ? 2 : 1).join("");
}
function avatar(name, cls = "", group = false) {
  const node = el("span", "av " + cls + (group ? " grp" : ""), initials(name, group));
  node.style.setProperty("--h", hue(name));
  return node;
}
function paintAvatar(node, name, group = false) {
  node.textContent = initials(name, group);
  node.classList.toggle("grp", group);
  node.style.setProperty("--h", hue(name));
}
const clock = (t) => new Date(t).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
const preciseClock = (t) => new Date(t).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false }) +
  "." + String(Math.floor(t % 1000)).padStart(3, "0");
function dayLabel(t) {
  const d = new Date(t), today = new Date();
  const diff = Math.round((new Date(today.toDateString()) - new Date(d.toDateString())) / 864e5);
  if (diff === 0) return "Today";
  if (diff === 1) return "Yesterday";
  return d.toLocaleDateString([], { weekday: "long", month: "short", day: "numeric" });
}
function listTime(t) {
  const d = new Date(t), today = new Date();
  if (d.toDateString() === today.toDateString()) return clock(t);
  const diff = Math.round((new Date(today.toDateString()) - new Date(d.toDateString())) / 864e5);
  return diff === 1 ? "Yesterday" : d.toLocaleDateString([], { day: "numeric", month: "numeric", year: "2-digit" });
}
const ms = (value) => (value < 10 ? value.toFixed(1) : Math.round(value)) + " ms";
const EMOJI_ONLY = /^(?:\p{Extended_Pictographic}|\p{Emoji_Modifier}|‍|️|\s){1,24}$/u;
function emojiOnly(text) {
  if (!EMOJI_ONLY.test(text) || !/\p{Extended_Pictographic}/u.test(text)) return false;
  return [...new Intl.Segmenter().segment(text.trim())].length <= 3;
}

// ---------- status, errors, theme ----------
function status(text, kind = "busy") {
  const pill = byId("status");
  pill.dataset.state = kind;
  pill.querySelector("span").textContent = text;
  state.connected = kind === "live";
  byId("me-via").textContent = kind === "live" ? "Connected · " + (state.mode === "socket" ? "Live (RLP)" : "Polling") : text;
  renderBanner();
}
function error(err) {
  const text = err?.message || "";
  byId("error").textContent = text;
  clearTimeout(errorTimer);
  if (text) errorTimer = setTimeout(() => { byId("error").textContent = ""; }, 5000);
}
function setTheme(theme) {
  document.documentElement.dataset.theme = theme;
  localStorage.setItem("synack-theme", theme);
  document.querySelector('meta[name="theme-color"]').content = theme === "dark" ? "#202c33" : "#f0f2f5";
  byId("theme").querySelectorAll("button").forEach((b) => b.setAttribute("aria-checked", String(b.dataset.themeSet === theme)));
  drawSpark();
}
function label(room) { return room.title || room.users.find((user) => user !== state.user) || room.users[0]; }
function online(user) { return state.presence.find((p) => p.user === user); }
function chatOpen() { return !matchMedia("(max-width: 760px)").matches || document.body.classList.contains("open-chat"); }

// ---------- rooms / chat list ----------
async function refreshRooms() {
  const user = state.user;
  const result = await api("state");
  if (state.user !== user) return;
  const changed = JSON.stringify(result.rooms) !== JSON.stringify(state.rooms);
  state.rooms = result.rooms;
  if (!changed) return;
  if (state.room && !state.rooms.some((room) => room.id === state.room)) state.room = "";
  renderRooms();
  renderConversation();
}

function lastMessage(roomId) {
  let last;
  for (const message of state.messages.values()) if (message.room === roomId) last = message;
  return last;
}

function renderRooms() {
  const list = byId("rooms");
  const q = state.search.trim().toLowerCase();
  const outbox = state.user ? queue(state.user) : [];
  const rooms = state.rooms
    .map((room) => ({ room, last: lastMessage(room.id), queued: outbox.filter((e) => e.room === room.id).pop() }))
    .filter(({ room }) => !q || label(room).toLowerCase().includes(q) || room.users.some((u) => u.includes(q)) ||
      [...state.messages.values()].some((m) => m.room === room.id && m.body.toLowerCase().includes(q)))
    .sort((a, b) => (b.queued ? Infinity : b.last?.id || 0) - (a.queued ? Infinity : a.last?.id || 0));
  list.replaceChildren(...rooms.map(({ room, last, queued }) => {
    const li = el("li");
    const button = el("button", "room");
    button.type = "button";
    button.setAttribute("role", "option");
    button.setAttribute("aria-selected", String(room.id === state.room && chatOpen()));
    button.dataset.room = room.id;
    const name = label(room);
    const av = avatar(name, "", Boolean(room.title));
    if (!room.title && online(name)) av.append(el("i", "on-dot"));
    const body = el("span", "room-body");
    const text = el("span", "room-text");
    const preview = el("small");
    if (queued) {
      preview.append(icon("i-clock"), el("span", "", "In outbox: " + queued.body));
    } else if (last) {
      if (last.sender === state.user) preview.append(ticks());
      preview.append(el("span", "", (room.title && last.sender !== state.user ? last.sender + ": " : "") + last.body));
    } else {
      preview.append(el("span", "", room.title ? room.users.join(", ") : "Say hi 👋"));
    }
    text.append(el("b", "", name), preview);
    const unread = state.unread.get(room.id) || 0;
    const meta = el("span", "room-meta" + (unread ? " unread" : ""), last ? listTime(last.created) : "");
    if (unread) meta.append(el("span", "badge", unread > 99 ? "99+" : String(unread)));
    body.append(text, meta);
    button.append(av, body);
    li.append(button);
    return li;
  }));
  const total = [...state.unread.values()].reduce((a, b) => a + b, 0);
  const badge = byId("tab-badge");
  badge.hidden = !total;
  badge.textContent = total > 99 ? "99+" : total;
  document.title = total ? `(${total}) SynAck` : "SynAck";
}
let roomsFrame = 0;
function scheduleRooms() { if (!roomsFrame) roomsFrame = requestAnimationFrame(() => { roomsFrame = 0; renderRooms(); }); }

function selectRoom(id) {
  const unread = state.unread.get(id) || 0;
  state.room = id;
  state.unread.delete(id);
  document.body.classList.add("open-chat");
  renderRooms();
  renderConversation(unread);
  if (!matchMedia("(max-width: 760px)").matches) byId("composer").body.focus();
}
function closeChat() {
  document.body.classList.remove("open-chat");
  renderRooms();
}

async function openDirect(user) {
  const existing = state.rooms.find((room) => !room.title && room.users.length === 2 && room.users.includes(user));
  if (existing) { selectRoom(existing.id); return; }
  try {
    const result = await api("rooms", { users: [user], title: "" });
    await refreshRooms();
    selectRoom(result.room);
  } catch (err) { error(err); }
}

// ---------- presence ----------
function renderHere() {
  const others = state.presence.filter((p) => p.user !== state.user);
  byId("here").replaceChildren(...others.map((p) => {
    const chip = el("button", "chip");
    chip.type = "button";
    chip.dataset.user = p.user;
    chip.title = `${p.user} · ${p.via === "rlp" ? "Live (RLP)" : "Polling"}` + (p.rtt_ms != null ? ` · ${p.rtt_ms} ms` : "");
    chip.append(avatar(p.user, "sm"), el("span", "", p.user), el("i", "dot"));
    return chip;
  }));
  setMetric("online", String(state.presence.length));
}

// ---------- conversation ----------
function renderConversation(unreadCount = 0) {
  const room = state.rooms.find((item) => item.id === state.room);
  byId("placeholder").hidden = Boolean(room);
  if (!room) { byId("messages").replaceChildren(); return; }
  const name = label(room);
  byId("title").textContent = name;
  paintAvatar(byId("room-avatar"), name, Boolean(room.title));
  renderSubtitle();
  const list = byId("messages");
  list.replaceChildren();
  const roomMessages = [...state.messages.values()].filter((m) => m.room === room.id);
  let lineAt = -1;
  if (unreadCount) {
    let seen = 0;
    for (let i = roomMessages.length - 1; i >= 0; i--) {
      if (roomMessages[i].sender !== state.user && ++seen === unreadCount) { lineAt = i; break; }
    }
  }
  roomMessages.forEach((message, i) => {
    if (i === lineAt) list.append(el("li", "unread-line", unreadCount + (unreadCount === 1 ? " unread message" : " unread messages")));
    appendMessage(message, false);
  });
  renderPending();
  const line = list.querySelector(".unread-line");
  if (line) line.scrollIntoView({ block: "center" }); else list.scrollTop = list.scrollHeight;
}

function renderSubtitle() {
  const room = state.rooms.find((item) => item.id === state.room);
  if (!room) return;
  const sub = byId("subtitle");
  if (room.title) {
    sub.textContent = room.users.map((u) => (u === state.user ? "you" : u)).join(", ");
    sub.className = "";
    return;
  }
  const other = online(label(room));
  sub.className = other ? "live" : "";
  sub.textContent = other
    ? "online · " + (other.via === "rlp" ? "Live (RLP)" : "Polling") + (other.rtt_ms != null ? " · " + ms(other.rtt_ms) : "")
    : "offline · messages wait on the server";
}

function lastBubble(list) {
  const items = list.querySelectorAll(".b:not(.pending)");
  return items[items.length - 1];
}

function latencyOf(id) {
  const nonce = state.acked.get(id);
  const sent = nonce && state.sent.get(nonce);
  const meta = state.meta.get(id);
  return sent && meta ? meta.t - sent.t0 : null;
}

function bubbleMeta(message, mine) {
  const meta = el("span", "meta");
  const latency = mine ? latencyOf(message.id) : null;
  if (latency != null) meta.append(el("span", "lat", ms(latency)));
  meta.append(clock(message.created));
  if (mine) meta.append(ticks());
  return meta;
}

function appendMessage(message, scroll = true) {
  const list = byId("messages");
  const before = list.querySelector(".pending");
  const previous = lastBubble(list);
  const mine = message.sender === state.user;
  const day = new Date(message.created).toDateString();
  const room = state.rooms.find((r) => r.id === message.room);
  if (!previous || previous.dataset.day !== day) list.insertBefore(el("li", "day", dayLabel(message.created)), before);
  const continues = previous && previous.dataset.sender === message.sender && previous.dataset.day === day
    && message.created - Number(previous.dataset.created) < 5 * 60e3;
  const big = emojiOnly(message.body);
  const item = el("li", "b " + (mine ? "out" : "in") + (continues ? "" : " first") + (big ? " emoji" : ""));
  Object.assign(item.dataset, { sender: message.sender, day, created: message.created, id: message.id });
  item.style.setProperty("--h", hue(message.sender));
  if (room?.title && !mine && !continues && !big) item.append(el("span", "who", message.sender));
  item.append(el("span", "txt", message.body), bubbleMeta(message, mine));
  list.insertBefore(item, before);
  if (scroll && (list.scrollHeight - list.scrollTop - list.clientHeight < 240 || mine)) list.scrollTop = list.scrollHeight;
}

function renderPending() {
  const list = byId("messages");
  list.querySelectorAll(".pending").forEach((node) => node.remove());
  if (!state.user || !state.room) return;
  const done = new Set(state.acked.values());
  let first = true;
  for (const entry of queue(state.user)) {
    if (entry.room !== state.room || done.has(entry.nonce)) continue;
    const item = el("li", "b out pending" + (first ? " first" : "") + (state.connected ? "" : " queued"));
    first = false;
    item.dataset.nonce = entry.nonce;
    const meta = el("span", "meta");
    meta.append(icon("i-clock"));
    item.append(el("span", "txt", entry.body), meta);
    list.append(item);
  }
  list.scrollTop = list.scrollHeight;
}

function renderBanner() {
  const banner = byId("banner");
  if (!state.user) { banner.hidden = true; return; }
  const waiting = queue(state.user).length;
  banner.hidden = state.connected;
  byId("banner-text").textContent = navigator.onLine ? "Connecting to the server…" : "No Wi-Fi. Retrying automatically…";
  const ob = byId("banner-outbox");
  ob.hidden = !waiting;
  ob.textContent = waiting + " in outbox";
  byId("messages").querySelectorAll(".pending").forEach((node) => node.classList.toggle("queued", !state.connected));
}

// Show a message that net-reliability.js's receive() has already deduplicated.
function showMessage(message, raw, via) {
  state.meta.set(message.id, { t: performance.now(), raw, via });
  const nonce = state.acked.get(message.id);
  if (nonce) byId("messages").querySelector(`.pending[data-nonce="${nonce}"]`)?.remove();
  if (message.room === state.room) appendMessage(message);
  if (state.live && message.sender !== state.user && !(message.room === state.room && chatOpen() && !document.hidden)) {
    state.unread.set(message.room, (state.unread.get(message.room) || 0) + 1);
  }
  if (!state.rooms.some((room) => room.id === message.room)) refreshRooms().catch(() => {});
  scheduleRooms();
}

function acknowledged(nonce, id, ackFrame) {
  const sent = state.sent.get(nonce);
  if (sent) { sent.ackT = performance.now(); sent.ackFrame = ackFrame; sent.id = id; }
  state.acked.set(id, nonce);
  const list = byId("messages");
  if (state.messages.has(id)) {
    list.querySelector(`.pending[data-nonce="${nonce}"]`)?.remove();
    const bubble = list.querySelector(`.b[data-id="${id}"]`);
    if (bubble) bubble.querySelector(".meta").replaceWith(bubbleMeta(state.messages.get(id), true));
  } else {
    const meta = list.querySelector(`.pending[data-nonce="${nonce}"] .meta`);
    if (meta) meta.replaceChildren(ticks());
  }
  scheduleRooms();
}

// ---------- message journey sheet ----------
function showInfo(id) {
  const message = state.messages.get(id);
  if (!message) return;
  const mine = message.sender === state.user;
  const meta = state.meta.get(id) || {};
  const nonce = state.acked.get(id);
  const sent = nonce && state.sent.get(nonce);
  const via = (sent?.mode || meta.via) === "poll" ? "Polling" : "Live (RLP)";
  const box = byId("info");
  box.replaceChildren();
  box.append(el("p", "jsub", `Message #${id} · ${utf8Length(message.body)} bytes`));
  const tl = el("div", "tl");
  const step = (title, sub, dt, wait) => {
    const row = el("div", wait ? "wait" : "");
    row.append(el("b", "", title), el("small", "", sub));
    if (dt != null) row.append(el("span", "dt", "+" + ms(dt)));
    tl.append(row);
  };
  if (mine && sent) {
    step("Left your phone", preciseClock(sent.wall) + " · " + (sent.mode === "poll" ? "POST /api/messages" : "SEND frame"));
    step("Saved by the server", `stored as #${id} · ` + (sent.mode === "poll" ? "200 accepted" : "ACK received"), sent.ackT - sent.t0);
    if (meta.t) step("Delivered back to every member", (meta.via === "poll" ? "returned by a poll" : "pushed as MSG " + id) + " (you included)", meta.t - sent.t0);
    else step("Delivering to members…", "waiting for the push", null, true);
  } else {
    step(mine ? "Sent by you" : "Sent by " + message.sender, "server clock " + preciseClock(message.created));
    step("Saved by the server", `stored as #${id}`);
    step("Reached this phone", meta.t ? (meta.via === "poll" ? "returned by a poll" : "pushed as MSG " + id) : "loaded from history");
  }
  box.append(tl);
  const kv = el("div", "kv");
  const pair = (k, v) => { const d = el("div"); d.append(el("small", "", k), el("b", "", v)); kv.append(d); };
  pair("Size", utf8Length(message.body) + " B");
  pair(sent ? "Retries" : "Characters", sent ? String(Math.max(0, sent.tries - 1)) : String([...message.body].length));
  pair("Protocol", via);
  box.append(kv);
  const raw = el("pre", "raw");
  const line = (dir, text) => {
    if (!text) return;
    const nl = text.indexOf("\n");
    const head = nl < 0 ? text : text.slice(0, nl);
    const [cmd, ...rest] = head.split(" ");
    raw.append(el("span", "d", dir + " "), el("span", "k", cmd), " " + rest.join(" ") + "\n");
    if (nl >= 0) raw.append("  " + text.slice(nl + 1).replace(/\n/g, "\n  ") + "\n");
  };
  if (sent) { line("→", sent.frame); line("←", sent.ackFrame); }
  line("←", meta.raw);
  if (raw.childNodes.length) box.append(raw);
  byId("sheet-info").hidden = false;
}

// ---------- raw traffic log (Network tab) ----------
const WIRE_MAX = 150;
function wire(dir, text, control = false) {
  const log = byId("wire-log");
  const item = el("li", dir + (control ? " ctl" : ""));
  const split = text.indexOf("\n");
  const header = split < 0 ? text : text.slice(0, split);
  const [command, ...rest] = header.split(" ");
  item.append(el("span", "d", dir === "out" ? "→" : "←"), el("span", "cmd", command), " " + rest.join(" "), el("span", "sz", utf8Length(text) + " B"));
  if (split >= 0) item.append(el("span", "body", text.slice(split + 1)));
  const stick = log.scrollTop + log.clientHeight >= log.scrollHeight - 30;
  log.append(item);
  while (log.childElementCount > WIRE_MAX) log.firstElementChild.remove();
  if (stick) log.scrollTop = log.scrollHeight;
}

// ---------- telemetry ----------
const rateHistory = [];
function setMetric(key, value) {
  const node = byId("metrics").querySelector(`[data-k="${key}"]`);
  if (!node || node.textContent === value) return;
  node.textContent = value;
  node.classList.remove("flash"); void node.offsetWidth; node.classList.add("flash");
}
function drawSpark() {
  const canvas = byId("spark");
  const ratio = devicePixelRatio || 1;
  const w = canvas.clientWidth, h = canvas.clientHeight;
  if (!w) return;
  canvas.width = w * ratio; canvas.height = h * ratio;
  const ctx = canvas.getContext("2d");
  ctx.scale(ratio, ratio);
  const accent = getComputedStyle(document.documentElement).getPropertyValue("--accent-2").trim() || "#00a884";
  const max = Math.max(1, ...rateHistory);
  const step = w / 39;
  const pts = rateHistory.map((v, i) => [w - (rateHistory.length - 1 - i) * step, h - 6 - (v / max) * (h - 14)]);
  if (pts.length < 2) return;
  ctx.beginPath(); ctx.moveTo(pts[0][0], h);
  pts.forEach(([x, y]) => ctx.lineTo(x, y));
  ctx.lineTo(pts[pts.length - 1][0], h);
  ctx.globalAlpha = .15; ctx.fillStyle = accent; ctx.fill(); ctx.globalAlpha = 1;
  ctx.beginPath(); pts.forEach(([x, y], i) => (i ? ctx.lineTo(x, y) : ctx.moveTo(x, y)));
  ctx.strokeStyle = accent; ctx.lineWidth = 2; ctx.lineJoin = "round"; ctx.stroke();
}

async function updateSidebar() {
  if (!state.user) return;
  try {
    await refreshRooms();
    const [metrics, presence] = await Promise.all([api("metrics"), api("presence")]);
    setMetric("ws", String(metrics.websockets));
    setMetric("polls", String(metrics.pending_polls));
    setMetric("rtt", metrics.websocket_rtt_ms === null ? "–" : ms(metrics.websocket_rtt_ms));
    setMetric("rate", metrics.messages_per_second.toFixed(1));
    setMetric("kb", (metrics.bytes_out_per_second / 1024).toFixed(1) + " KB/s");
    rateHistory.push(metrics.messages_per_second);
    if (rateHistory.length > 40) rateHistory.shift();
    drawSpark();
    if (JSON.stringify(presence.online) !== JSON.stringify(state.presence)) {
      state.presence = presence.online;
      renderHere();
      renderSubtitle();
      scheduleRooms();
    }
    flush();
  } catch (err) {
    if (err.status === 401) await endSession();
  }
}

// ---------- sign-in network map ----------
// A fixed illustration: four phones around the laptop, with packets travelling
// phone -> laptop -> next phone. It does not depend on who is actually online.
function drawLan() {
  byId("lan-caption").replaceChildren("You're on ", Object.assign(el("b"), { textContent: location.hostname }),
    ". Every phone on this Wi-Fi chats through this laptop.");
  byId("lan-host").textContent = location.host;
  const lan = byId("lan");
  lan.querySelectorAll(".dev").forEach((node) => node.remove());
  const svg = lan.querySelector(".lan-lines");
  svg.replaceChildren();
  const cx = 130, cy = 110, rx = 104, ry = 86;
  const ns = "http://www.w3.org/2000/svg";
  const phones = [1, 2, 3, 4].map((n, i) => {
    const angle = -Math.PI * 3 / 4 + (i * Math.PI) / 2;  // the four corners
    return { n, x: cx + rx * Math.cos(angle), y: cy + ry * Math.sin(angle) };
  });
  phones.forEach((p, i) => {
    const path = document.createElementNS(ns, "path");
    path.setAttribute("d", `M${cx} ${cy}L${p.x.toFixed(1)} ${p.y.toFixed(1)}`);
    svg.append(path);
    const dev = el("div", "dev");
    dev.style.left = p.x + "px"; dev.style.top = p.y + "px";
    dev.style.animationDelay = i * .08 + "s";
    const face = el("span", "av", String(p.n));
    face.style.setProperty("--h", [150, 210, 30, 280][i]);
    dev.append(face, el("span", "", "phone " + p.n));
    lan.append(dev);
    // A packet travels from this phone through the laptop to the next phone.
    const next = phones[(i + 1) % phones.length];
    const dot = document.createElementNS(ns, "circle");
    dot.setAttribute("r", "4");
    if (i % 2) dot.setAttribute("class", "alt");
    const move = document.createElementNS(ns, "animateMotion");
    move.setAttribute("dur", (2 + i * .4) + "s");
    move.setAttribute("repeatCount", "indefinite");
    move.setAttribute("path", `M${p.x} ${p.y}L${cx} ${cy}L${next.x} ${next.y}`);
    dot.append(move);
    svg.append(dot);
  });
}
function startLan() { drawLan(); }

// ---------- session ----------
async function startSession(user) {
  state.user = user;
  state.live = false;
  byId("login").hidden = true;
  byId("app").hidden = false;
  byId("me-name").textContent = user;
  paintAvatar(byId("me-avatar"), user);
  renderRooms();
  renderConversation();
  connect();
  await updateSidebar();
  if (state.user === user) timer = setInterval(updateSidebar, 2000);
}

async function endSession() {
  stopTransport();
  clearInterval(timer);
  Object.assign(state, { user: "", room: "", rooms: [], cursor: 0, messages: new Map(), unread: new Map(),
    acked: new Map(), sent: new Map(), meta: new Map(), live: false, presence: [], search: "" });
  rateHistory.length = 0;
  document.body.classList.remove("open-chat");
  byId("app").hidden = true;
  byId("login").hidden = false;
  byId("rooms").replaceChildren();
  byId("here").replaceChildren();
  byId("wire-log").replaceChildren();
  byId("search").value = "";
  ["composer", "create", "credentials"].forEach((id) => byId(id).reset());
  document.querySelectorAll(".sheet-wrap").forEach((s) => { s.hidden = true; });
  showView("chats");
  updateBytes();
  document.title = "SynAck";
  startLan();
}

function setMode(next) {
  state.mode = next;
  localStorage.setItem("relay-mode", next);
  byId("protocol").querySelectorAll("button").forEach((b) => b.setAttribute("aria-checked", String(b.dataset.mode === next)));
}

function showView(name) {
  for (const view of ["chats", "network", "profile"]) byId("view-" + view).hidden = view !== name;
  byId("tabs").querySelectorAll("button").forEach((b) => b.classList.toggle("on", b.dataset.view === name));
  byId("side-title").textContent = name === "chats" ? "SynAck" : name === "network" ? "Network" : "Profile";
  if (name === "network") { drawSpark(); const log = byId("wire-log"); log.scrollTop = log.scrollHeight; }
}

function updateBytes() {
  const input = byId("composer").body;
  input.style.height = "auto";                      // grow with the text, up to 5 lines (CSS max-height)
  if (input.value && input.scrollHeight) input.style.height = input.scrollHeight + "px";  // 0 while hidden
  const value = input.value;
  const bytes = utf8Length(value);
  const node = byId("bytes");
  node.textContent = bytes + " B";
  node.classList.toggle("multi", bytes !== value.length);
  node.title = value.length + " characters · " + bytes + " bytes in UTF-8 (the size declared in the RLP header)";
}

function openCreate(preset) {
  const form = byId("create");
  form.reset();
  if (preset) form.users.value = preset;
  const others = state.presence.filter((p) => p.user !== state.user);
  byId("pick").replaceChildren(...others.map((p) => {
    const chip = el("button", "chip");
    chip.type = "button";
    chip.dataset.user = p.user;
    chip.setAttribute("aria-pressed", "false");
    chip.append(avatar(p.user, "sm"), el("span", "", p.user), el("i", "dot"));
    return chip;
  }));
  byId("sheet-create").hidden = false;
  form.users.focus();
}
function pickedUsers() {
  return byId("create").users.value.split(",").map((u) => u.trim().toLowerCase()).filter(Boolean);
}

// ---------- events ----------
byId("credentials").onsubmit = async (event) => {
  event.preventDefault();
  error(null);
  const form = event.currentTarget;
  try {
    const result = await api(event.submitter?.value || "login", Object.fromEntries(new FormData(form)));
    form.reset();
    await startSession(result.user);
  } catch (err) { error(err); }
};
byId("logout").onclick = async () => {
  try { await api("logout", {}); await endSession(); error(null); }
  catch (err) { error(err); }
};
byId("rooms").onclick = (event) => {
  const button = event.target.closest(".room");
  if (button) selectRoom(button.dataset.room);
};
byId("here").onclick = (event) => {
  const chip = event.target.closest(".chip");
  if (chip) openDirect(chip.dataset.user);
};
byId("search").oninput = (event) => { state.search = event.target.value; renderRooms(); };
byId("protocol").onclick = (event) => {
  const button = event.target.closest("button[data-mode]");
  if (!button || button.dataset.mode === state.mode) return;
  setMode(button.dataset.mode);
  connect();
};
byId("theme").onclick = (event) => {
  const button = event.target.closest("button[data-theme-set]");
  if (button) setTheme(button.dataset.themeSet);
};
byId("tabs").onclick = (event) => {
  const button = event.target.closest("button[data-view]");
  if (button) showView(button.dataset.view);
};
byId("new-room").onclick = () => openCreate();
byId("pick").onclick = (event) => {
  const chip = event.target.closest(".chip");
  if (!chip) return;
  const users = new Set(pickedUsers());
  if (users.has(chip.dataset.user)) users.delete(chip.dataset.user); else users.add(chip.dataset.user);
  byId("create").users.value = [...users].join(", ");
  byId("create").users.dispatchEvent(new Event("input"));
};
byId("create").users.addEventListener("input", () => {
  const users = new Set(pickedUsers());
  byId("pick").querySelectorAll(".chip").forEach((c) => c.setAttribute("aria-pressed", String(users.has(c.dataset.user))));
});
byId("create").onsubmit = async (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  try {
    const result = await api("rooms", { users: pickedUsers(), title: new FormData(form).get("title") });
    await refreshRooms();
    byId("sheet-create").hidden = true;
    showView("chats");
    selectRoom(result.room);
    error(null);
  } catch (err) { error(err); }
};
document.querySelectorAll(".sheet-wrap").forEach((wrap) => {
  wrap.onclick = (event) => { if (event.target === wrap || event.target.closest("[data-close]")) wrap.hidden = true; };
});
byId("messages").onclick = (event) => {
  const bubble = event.target.closest(".b[data-id]");
  if (bubble && !getSelection().toString()) showInfo(Number(bubble.dataset.id));
};
byId("back").onclick = closeChat;
document.addEventListener("keydown", (event) => {
  if (event.key !== "Escape") return;
  const open = [...document.querySelectorAll(".sheet-wrap")].find((s) => !s.hidden);
  if (open) open.hidden = true; else if (document.body.classList.contains("open-chat")) closeChat();
});
byId("composer").onsubmit = (event) => {
  event.preventDefault();
  const form = event.currentTarget;
  const body = new FormData(form).get("body").trim();
  if (!body || !state.room) return;
  try {
    enqueue(state.room, body);
    form.reset();
    updateBytes();
    renderPending();
    scheduleRooms();
    flush();
  } catch (err) { error(err); }
};
byId("composer").body.addEventListener("input", updateBytes);
// Enter sends; Shift+Enter starts a new line. On phones (touch) Enter always adds a line and the
// send button sends, like WhatsApp. isComposing keeps Arabic/Asian keyboards from sending mid-word.
byId("composer").body.addEventListener("keydown", (event) => {
  if (event.key !== "Enter" || event.shiftKey || event.isComposing || matchMedia("(pointer: coarse)").matches) return;
  event.preventDefault();
  byId("composer").requestSubmit();
});
byId("wire-clear").onclick = () => byId("wire-log").replaceChildren();
document.addEventListener("visibilitychange", () => {
  if (!document.hidden && state.room && chatOpen() && state.unread.has(state.room)) { state.unread.delete(state.room); scheduleRooms(); }
});
window.addEventListener("online", () => { renderBanner(); connect(); });
window.addEventListener("offline", () => { if (state.user) status("Offline", "down"); });
window.addEventListener("resize", drawSpark);

setMode(state.mode);
setTheme(document.documentElement.dataset.theme);
updateBytes();
api("state").then((result) => startSession(result.user)).catch(() => startLan());
