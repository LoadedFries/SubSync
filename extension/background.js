// background.js — MV3 service worker.
//
// Responsibilities
//  - Capture request headers (User-Agent, Origin, Referer, Cookie) for media
//    requests, so the backend can replay them and bypass CDN gates.
//  - Talk HTTP to the local FastAPI backend: start / seek / pause / resume / stop.
//  - Hold one EventSource per session and forward subtitle events to the
//    appropriate content script frame via long-lived Port.

const BACKEND = "http://127.0.0.1:8765";

// Forward debug events to backend's /debug/log so a single `tail -f` on the
// backend shows both ends of the pipeline. Non-blocking; failures swallowed.
function dbg(tag, extra) {
  try {
    fetch(`${BACKEND}/debug/log`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ tag, frame: "bg", ...(extra || {}) }),
      keepalive: true,
    }).catch(() => {});
  } catch {}
}

// sessionId -> { port, es, tabId, frameId, url }
const SESSIONS = new Map();

// Header capture: ringbuffer of recent media requests keyed by URL prefix.
// We store the last 64 requests; lookup is "does any captured URL start with
// or match the requested URL". The HLS manifest and the chunk requests share
// hostnames/paths, so capturing one of them is enough for the backend.
const HEADER_CACHE = new Map(); // url -> {headers, ts}
const HEADER_CACHE_MAX = 128;

const INTERESTING_HEADERS = new Set([
  "user-agent",
  "referer",
  "origin",
  "cookie",
  "authorization",
  "accept-language",
]);

// Only streaming manifests count — direct .mp4/.webm/.ts/.m4s assets are
// often icons, ads, previews, or HLS segments we don't need to track.
const MEDIA_RE = /\.(m3u8|mpd)(\?|#|$)/i;

function onSendHeadersHandler(details) {
  try {
    if (!MEDIA_RE.test(details.url)) return;
    const h = {};
    for (const { name, value } of details.requestHeaders || []) {
      if (INTERESTING_HEADERS.has(name.toLowerCase())) {
        h[name] = value;
      }
    }
    if (Object.keys(h).length === 0) return;
    console.log("[SubSync bg] media request:", details.url, Object.keys(h));
    dbg("hdr_capture", { url: details.url, keys: Object.keys(h) });
    HEADER_CACHE.set(details.url, { headers: h, ts: Date.now() });
    if (HEADER_CACHE.size > HEADER_CACHE_MAX) {
      const oldest = [...HEADER_CACHE.entries()].sort(
        (a, b) => a[1].ts - b[1].ts
      )[0];
      if (oldest) HEADER_CACHE.delete(oldest[0]);
    }
  } catch (e) {
    console.warn("[SubSync bg] header capture:", e);
  }
}

// Chrome requires "extraHeaders" to surface Cookie/Authorization/Set-Cookie.
// Firefox returns those headers without the flag, and throws if you pass it.
// Try the richer spec first; on rejection, fall back.
function registerHeaderCapture() {
  const filter = { urls: ["<all_urls>"] };
  try {
    chrome.webRequest.onSendHeaders.addListener(
      onSendHeadersHandler,
      filter,
      ["requestHeaders", "extraHeaders"]
    );
    console.log("[SubSync bg] header capture: requestHeaders+extraHeaders");
  } catch (e) {
    chrome.webRequest.onSendHeaders.addListener(
      onSendHeadersHandler,
      filter,
      ["requestHeaders"]
    );
    console.log("[SubSync bg] header capture: requestHeaders only (Firefox)");
  }
}
registerHeaderCapture();

function lookupHeaders(url) {
  if (HEADER_CACHE.has(url)) return HEADER_CACHE.get(url).headers;
  // Fall back to any captured URL with the same origin + path prefix.
  try {
    const u = new URL(url);
    const key = u.origin + u.pathname.split("/").slice(0, -1).join("/");
    for (const [k, v] of [...HEADER_CACHE.entries()].reverse()) {
      try {
        const ku = new URL(k);
        if (ku.origin === u.origin) return v.headers;
      } catch {}
    }
  } catch {}
  return {};
}

// ---------- backend HTTP helpers ------------------------------------------

async function backend(path, body) {
  const r = await fetch(`${BACKEND}${path}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  if (!r.ok) throw new Error(`backend ${path} ${r.status}`);
  return r.json();
}

// ---------- SSE relay ------------------------------------------------------

function openEventStream(sessionId) {
  const url = `${BACKEND}/session/stream?sessionId=${encodeURIComponent(sessionId)}`;
  console.log("[SubSync bg] SSE fetch starting", url);
  const ctrl = new AbortController();
  (async () => {
    try {
      const resp = await fetch(url, { signal: ctrl.signal });
      console.log("[SubSync bg] SSE response status", resp.status, "body?", !!resp.body);
      if (!resp.ok || !resp.body) throw new Error(`sse ${resp.status}`);
      const reader = resp.body.getReader();
      const dec = new TextDecoder();
      let buf = "";
      let firstChunkLogged = false;
      while (true) {
        const { value, done } = await reader.read();
        if (done) {
          console.log("[SubSync bg] SSE EOF for", sessionId);
          break;
        }
        const chunk = dec.decode(value, { stream: true });
        if (!firstChunkLogged) {
          console.log("[SubSync bg] SSE first chunk:", JSON.stringify(chunk).slice(0, 200));
          dbg("sse_first", { sessionId, preview: chunk.slice(0, 120) });
          firstChunkLogged = true;
        }
        buf += chunk;
        // SSE separates events with a blank line. Accept both \n\n and \r\n\r\n.
        let idx;
        while (true) {
          const a = buf.indexOf("\n\n");
          const b = buf.indexOf("\r\n\r\n");
          if (a < 0 && b < 0) break;
          if (b >= 0 && (a < 0 || b < a)) {
            idx = b;
            const raw = buf.slice(0, idx);
            buf = buf.slice(idx + 4);
            handleSSEEvent(sessionId, raw);
          } else {
            idx = a;
            const raw = buf.slice(0, idx);
            buf = buf.slice(idx + 2);
            handleSSEEvent(sessionId, raw);
          }
        }
      }
    } catch (e) {
      if (e.name !== "AbortError") {
        console.warn(`[SubSync bg] SSE ${sessionId} closed:`, e);
      }
    }
  })();
  return ctrl;
}

function handleSSEEvent(sessionId, raw) {
  // Each SSE record is a set of "field: value" lines.
  let event = "message";
  let data = "";
  for (const line of raw.split("\n")) {
    if (line.startsWith("event:")) event = line.slice(6).trim();
    else if (line.startsWith("data:")) data += line.slice(5).trim();
  }
  const sess = SESSIONS.get(sessionId);
  if (!sess) return;
  if (event === "subtitle") {
    let payload;
    try {
      payload = JSON.parse(data);
    } catch {
      return;
    }
    console.log("[SubSync bg] subtitle from backend:", payload, "→ port?", !!sess.port);
    dbg("sub_from_be", { sessionId, hasPort: !!sess.port, payload });
    try {
      sess.port?.postMessage({ type: "subtitle", payload });
    } catch (e) {
      console.warn("[SubSync bg] port post failed:", e);
    }
  } else if (event === "end") {
    console.log("[SubSync bg] SSE end for session", sessionId);
    sess.es?.abort();
  } else if (event === "open") {
    console.log("[SubSync bg] SSE open for session", sessionId, "port?", !!sess.port);
    // Synthetic "I am alive" subtitle so we can prove the port round-trip
    // works without waiting for whisper output. Remove once stable.
    try {
      sess.port?.postMessage({
        type: "subtitle",
        payload: { start: 0, end: 0, text: "[SubSync ready]" },
      });
    } catch (e) {
      console.warn("[SubSync bg] test post failed:", e);
    }
  }
}

// ---------- session lifecycle ---------------------------------------------

async function startSession(msg, sender) {
  const { sessionId, url, startTime, pageUrl, userAgent, sourceLanguage, targetLanguage } = msg;
  const headers = lookupHeaders(url);
  if (Object.keys(headers).length === 0) {
    console.warn(
      "[SubSync bg] no captured headers for",
      url,
      "— synthesizing from pageUrl. Reload the page so webRequest can observe the manifest fetch."
    );
    try {
      const pu = new URL(pageUrl || url);
      headers["Origin"] = pu.origin;
      headers["Referer"] = pageUrl || pu.origin + "/";
    } catch {}
    if (userAgent) headers["User-Agent"] = userAgent;
  } else {
    console.log("[SubSync bg] starting with captured headers:", Object.keys(headers));
  }
  try {
    console.log("[SubSync bg] POST /session/start", sessionId);
    dbg("start_session", {
      sessionId,
      url,
      startTime: startTime || 0,
      hdrKeys: Object.keys(headers),
      sourceLanguage: sourceLanguage || null,
      targetLanguage: targetLanguage || null,
    });
    await backend("/session/start", {
      sessionId,
      url,
      headers,
      startTime: startTime || 0,
      sourceLanguage: sourceLanguage || null,
      targetLanguage: targetLanguage || null,
    });
    console.log("[SubSync bg] /session/start OK");
  } catch (e) {
    console.error("[SubSync bg] start failed:", e);
    dbg("start_session_failed", { sessionId, error: String(e) });
    return { ok: false, error: String(e) };
  }
  let sess = SESSIONS.get(sessionId);
  if (!sess) {
    sess = { port: null, es: null, tabId: sender.tab?.id, frameId: sender.frameId };
    SESSIONS.set(sessionId, sess);
  }
  sess.url = url;
  if (sess.es) sess.es.abort();
  console.log("[SubSync bg] opening SSE for session", sessionId, "port?", !!sess.port);
  sess.es = openEventStream(sessionId);
  return { ok: true };
}

async function seekSession(msg) {
  dbg("seek_to_be", {
    sessionId: msg.sessionId,
    time: msg.time,
    sourceLanguage: msg.sourceLanguage ?? null,
    targetLanguage: msg.targetLanguage ?? null,
  });
  try {
    await backend("/session/seek", {
      sessionId: msg.sessionId,
      time: msg.time,
      sourceLanguage: msg.sourceLanguage ?? null,
      targetLanguage: msg.targetLanguage ?? null,
    });
  } catch (e) {
    console.warn("[SubSync bg] seek:", e);
    dbg("seek_failed", { sessionId: msg.sessionId, error: String(e) });
  }
}

async function pauseSession(msg) {
  dbg("pause_to_be", { sessionId: msg.sessionId });
  try {
    await backend("/session/pause", { sessionId: msg.sessionId });
  } catch (e) {
    console.warn("[SubSync bg] pause:", e);
  }
}

async function resumeSession(msg) {
  dbg("resume_to_be", { sessionId: msg.sessionId });
  try {
    await backend("/session/resume", { sessionId: msg.sessionId });
  } catch (e) {
    console.warn("[SubSync bg] resume:", e);
  }
}

async function stopSession(msg) {
  dbg("stop_to_be", { sessionId: msg.sessionId });
  const sess = SESSIONS.get(msg.sessionId);
  if (sess?.es) sess.es.abort();
  SESSIONS.delete(msg.sessionId);
  try {
    await backend("/session/stop", { sessionId: msg.sessionId });
  } catch {}
}

// ---------- messaging ------------------------------------------------------

chrome.runtime.onConnect.addListener((port) => {
  if (!port.name.startsWith("subsync:")) return;
  const sessionId = port.name.slice("subsync:".length);
  let sess = SESSIONS.get(sessionId);
  if (!sess) {
    sess = { port: null, es: null };
    SESSIONS.set(sessionId, sess);
  }
  sess.port = port;
  console.log("[SubSync bg] port CONNECTED for session", sessionId);
  dbg("port_connect", { sessionId });
  port.onDisconnect.addListener(() => {
    const reason = chrome.runtime.lastError?.message;
    console.log("[SubSync bg] port DISCONNECTED for session", sessionId, reason);
    dbg("port_disconnect", { sessionId, reason });
    if (sess.port === port) sess.port = null;
  });
});

chrome.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  (async () => {
    switch (msg?.type) {
      case "subsync.start":
        sendResponse(await startSession(msg, sender));
        break;
      case "subsync.seek":
        await seekSession(msg);
        sendResponse({ ok: true });
        break;
      case "subsync.pause":
        await pauseSession(msg);
        sendResponse({ ok: true });
        break;
      case "subsync.resume":
        await resumeSession(msg);
        sendResponse({ ok: true });
        break;
      case "subsync.stop":
        await stopSession(msg);
        sendResponse({ ok: true });
        break;
      default:
        sendResponse({ ok: false, error: "unknown message" });
    }
  })();
  return true; // async response
});

// On tab close, best-effort tear down any sessions we know about.
chrome.tabs.onRemoved.addListener((tabId) => {
  for (const [sid, sess] of SESSIONS.entries()) {
    if (sess.tabId === tabId) {
      stopSession({ sessionId: sid });
    }
  }
});
