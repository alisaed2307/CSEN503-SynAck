"use strict";
// ---------- HTTP requests and JSON long polling (client side) ----------  Owner: Member 3
// Loaded before app.js. Uses `state`, `status`, `wire`, `receive` and `endSession`,
// which exist by the time these functions run.

// Every HTTP request gets a deadline. Without one, a request sent just as the Wi-Fi
// drops (with no TCP FIN/RST) can hang for minutes, and a hung POST would block the
// whole outbox. A timeout is treated like any network failure: the poll loop retries
// and the message stays queued with the same nonce, so the retry cannot duplicate it.
const REQUEST_TIMEOUT = 8000;  // ms; normal requests answer in well under a second
const POLL_TIMEOUT = 20000;    // ms; the server holds a long poll for up to 12 s

async function api(path, data, signal, timeout = REQUEST_TIMEOUT) {
  const deadline = new AbortController();
  const timer = setTimeout(() => deadline.abort(), timeout);
  const forward = () => deadline.abort();  // the caller's signal (e.g. switching protocols) still cancels
  if (signal?.aborted) deadline.abort();
  signal?.addEventListener("abort", forward, { once: true });
  const options = { signal: deadline.signal };
  if (data !== undefined) {
    options.method = "POST";
    options.headers = { "Content-Type": "application/json" };
    options.body = JSON.stringify(data);
  }
  try {
    const res = await fetch("/api/" + path, options);
    const payload = await res.json();
    if (!res.ok) throw Object.assign(new Error(payload.error), { status: res.status });
    return payload;
  } catch (err) {
    if (err.name === "AbortError" && !signal?.aborted) throw new Error("Request timed out");
    throw err;
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener("abort", forward);
  }
}

function retryDelay() { return new Promise((resolve) => setTimeout(resolve, 1000)); }

// The long-poll loop: ask for everything after our cursor; the server holds the request
// until a message exists (or 12 s pass), then we immediately ask again from `next`.
async function poll(generation, signal) {
  while (generation === state.generation) {
    wire("out", "GET /api/poll?after=" + state.cursor, true);
    const pending = api("poll?after=" + state.cursor, undefined, signal, POLL_TIMEOUT);
    flush();
    try {
      const result = await pending;
      if (generation !== state.generation) return;
      status("Live · Polling", "live");
      wire("in", "200 " + JSON.stringify({ next: result.next, messages: result.messages.length }) +
        (result.messages.length ? "\n" + result.messages.map((m) => `#${m.id} ${m.sender}: ${m.body}`).join("\n") : ""),
        !result.messages.length);
      result.messages.forEach((m) => receive(m, "200 " + JSON.stringify(m), "poll"));
      state.cursor = result.next;
      state.live = true;
    } catch (err) {
      if (generation !== state.generation) return;
      if (err.status === 401) { await endSession(); return; }
      status("Reconnecting…", "down");
      await retryDelay();
    }
  }
}
