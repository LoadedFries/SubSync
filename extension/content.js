// content.js — runs in every frame (including cross-origin iframes).
//
// Responsibilities
//  - Find <video> elements as they appear.
//  - Inject inject.js into the page world to sniff fetch/XHR for media URLs.
//  - Pick a "best" candidate URL (HLS > MP4 > <video>.currentSrc fallback).
//  - Tell the background worker to start a session, then receive subtitles
//    pushed back via runtime.sendMessage and paint them onto an overlay.
//  - Hook video.play/pause/seeked and forward to the backend.
//
// Frames: each frame runs its own copy. We don't try to coordinate cross-
// frame here — the frame that owns the <video> is the one that drives.

(() => {
  if (window.__subsyncContentLoaded) return;
  window.__subsyncContentLoaded = true;

  const SESSION_ID =
    (crypto.randomUUID && crypto.randomUUID()) ||
    `s_${Date.now()}_${Math.random().toString(36).slice(2)}`;

  let activeVideo = null;
  let overlay = null;
  let overlayText = null;
  let sessionStarted = false;
  let lastUrl = null;
  let candidateUrls = []; // {url, ts}
  // Every subtitle the backend ships, in arrival order. Each entry is
  // {start, end, text} with start/end in absolute video time. tickOverlay
  // picks the one whose window contains video.currentTime — so the painted
  // subtitle always corresponds to *what's playing now*, not to whatever
  // happened to arrive last.
  const subtitleBuffer = [];
  const SUBTITLE_BUFFER_MAX = 1000;
  // Tolerance around backend [start, end]. The trailing grace keeps the
  // line visible briefly after the spoken phrase ends; the leading grace
  // hides brief seek-jitter inside a window.
  const SHOW_GRACE_BEFORE = 0.3;
  const SHOW_GRACE_AFTER = 1.0;

  let bgPort = null;

  // Vertical offset (in px) applied to the subtitle text so the user can
  // drag it up/down. Persisted in localStorage so it survives reloads.
  let subtitleOffsetY = 0;
  try {
    const stored = parseFloat(localStorage.getItem("subsync.offsetY") || "0");
    if (Number.isFinite(stored)) subtitleOffsetY = stored;
  } catch {}

  // ---------- page-world sniffer message bridge ----------------------------
  // inject.js is now a world:"MAIN" content script (declared in manifest)
  // so the browser injects it natively, bypassing page CSP.

  const DBG = true;
  const log = (...a) => DBG && console.log("[SubSync]", ...a);

  log("content script loaded", { frame: location.href, top: window === top });

  window.addEventListener("message", (ev) => {
    if (ev.source !== window) return;
    const d = ev.data;
    if (!d || d.source !== "subsync-inject") return;
    log("page-world hit:", d.kind, d.url);
    addCandidate(d.url);
  });

  function addCandidate(url) {
    if (!url) return;
    if (candidateUrls.find((c) => c.url === url)) return;
    candidateUrls.push({ url, ts: Date.now() });
    log("candidate added:", url, "total=", candidateUrls.length);
    if (candidateUrls.length > 32) candidateUrls.shift();
    maybeStart();
  }

  function pickBestUrl() {
    // Only streaming manifests are valid session starters. currentSrc on a
    // <video> is almost always a blob: URL (MSE) or a decoration file
    // (screenshare.webm, ad pre-roll) — neither is usable for transcription.
    const ranks = [/\.m3u8/i, /\.mpd/i];
    for (const re of ranks) {
      const hit = [...candidateUrls].reverse().find((c) => re.test(c.url));
      if (hit) return hit.url;
    }
    return null;
  }

  // ---------- video discovery ----------------------------------------------

  function scanForVideo(root = document) {
    const v = root.querySelector && root.querySelector("video");
    if (v && !v.dataset.subsyncBound) bindVideo(v);
  }

  function bindVideo(v) {
    v.dataset.subsyncBound = "1";
    activeVideo = v;
    log("video element bound", { src: v.currentSrc, readyState: v.readyState });

    // Debounce seek — Firefox often fires `seeked` twice back-to-back after
    // loadedmetadata, which would kill+restart ffmpeg twice and burn HLS tokens.
    let seekTimer = null;
    const debouncedSeek = () => {
      if (seekTimer) clearTimeout(seekTimer);
      seekTimer = setTimeout(() => {
        seekTimer = null;
        sendAction("seek", { time: v.currentTime });
      }, 400);
    };

    v.addEventListener("play", () => sendAction("resume"));
    v.addEventListener("pause", () => sendAction("pause"));
    v.addEventListener("seeked", debouncedSeek);
    v.addEventListener("ended", () => sendAction("stop"));
    v.addEventListener("loadedmetadata", () => maybeStart());

    // If <video> already has a usable src
    if (v.currentSrc) addCandidate(v.currentSrc);

    attachOverlay(v);
    maybeStart();
  }

  const mo = new MutationObserver((muts) => {
    for (const m of muts) {
      for (const n of m.addedNodes || []) {
        if (n.nodeType !== 1) continue;
        if (n.tagName === "VIDEO") bindVideo(n);
        else if (n.querySelector) {
          const v = n.querySelector("video");
          if (v && !v.dataset.subsyncBound) bindVideo(v);
        }
      }
    }
  });

  function startObserver() {
    if (!document.body) {
      document.addEventListener("DOMContentLoaded", startObserver, { once: true });
      return;
    }
    mo.observe(document.body, { childList: true, subtree: true });
    scanForVideo();
  }
  startObserver();

  // ---------- overlay -------------------------------------------------------

  function attachOverlay(video) {
    if (overlay) overlay.remove();
    overlay = document.createElement("div");
    overlay.className = "subsync-overlay";
    overlayText = document.createElement("span");
    overlayText.className = "subsync-overlay-text";
    overlay.appendChild(overlayText);

    // Mount at the document root (or the fullscreen element when present)
    // so the overlay sits in its own stacking context above the player UI.
    // Combined with position: fixed (in overlay.css), this puts the subtitle
    // above every video-control z-index trap.
    mountOverlay();

    const reposition = () => {
      if (!overlay || !activeVideo) return;
      const r = activeVideo.getBoundingClientRect();
      // Viewport coordinates — position: fixed uses those directly.
      overlay.style.left = `${r.left}px`;
      overlay.style.top = `${r.top}px`;
      overlay.style.width = `${r.width}px`;
      overlay.style.height = `${r.height}px`;
    };
    reposition();
    new ResizeObserver(reposition).observe(video);
    window.addEventListener("resize", reposition);
    window.addEventListener("scroll", reposition, true);
    document.addEventListener("fullscreenchange", () => {
      mountOverlay();
      reposition();
    });

    applySubtitleOffset();
    attachDragHandlers();
  }

  function mountOverlay() {
    if (!overlay) return;
    const parent = document.fullscreenElement || document.documentElement;
    if (overlay.parentElement !== parent) {
      parent.appendChild(overlay);
    }
  }

  function applySubtitleOffset() {
    if (overlayText) {
      overlayText.style.transform = `translateY(${subtitleOffsetY}px)`;
    }
  }

  function attachDragHandlers() {
    if (!overlayText) return;
    let startClientY = 0;
    let startOffset = 0;
    let dragging = false;

    const onMove = (ev) => {
      if (!dragging) return;
      const y = ev.touches ? ev.touches[0].clientY : ev.clientY;
      subtitleOffsetY = startOffset + (y - startClientY);
      // Clamp loosely to the video box so it doesn't disappear off-screen.
      if (activeVideo) {
        const r = activeVideo.getBoundingClientRect();
        const maxUp = -(r.height * 0.85);
        const maxDown = r.height * 0.15;
        if (subtitleOffsetY < maxUp) subtitleOffsetY = maxUp;
        if (subtitleOffsetY > maxDown) subtitleOffsetY = maxDown;
      }
      applySubtitleOffset();
      ev.preventDefault();
    };

    const onUp = () => {
      if (!dragging) return;
      dragging = false;
      overlayText.classList.remove("subsync-dragging");
      document.removeEventListener("mousemove", onMove);
      document.removeEventListener("mouseup", onUp);
      document.removeEventListener("touchmove", onMove);
      document.removeEventListener("touchend", onUp);
      try {
        localStorage.setItem("subsync.offsetY", String(subtitleOffsetY));
      } catch {}
    };

    const onDown = (ev) => {
      const y = ev.touches ? ev.touches[0].clientY : ev.clientY;
      startClientY = y;
      startOffset = subtitleOffsetY;
      dragging = true;
      overlayText.classList.add("subsync-dragging");
      document.addEventListener("mousemove", onMove);
      document.addEventListener("mouseup", onUp);
      document.addEventListener("touchmove", onMove, { passive: false });
      document.addEventListener("touchend", onUp);
      ev.preventDefault();
      ev.stopPropagation();
    };

    overlayText.addEventListener("mousedown", onDown);
    overlayText.addEventListener("touchstart", onDown, { passive: false });
  }

  function receiveSubtitle(payload) {
    if (!payload || typeof payload.text !== "string") return;
    subtitleBuffer.push(payload);
    // Bound memory; drop oldest if we accumulate too many.
    if (subtitleBuffer.length > SUBTITLE_BUFFER_MAX) {
      subtitleBuffer.splice(0, subtitleBuffer.length - SUBTITLE_BUFFER_MAX);
    }
  }

  function pickActiveSubtitle(now) {
    // Newest-first so when whisper revises a phrase ("2 million." → "2
    // million kilograms.") the latest revision wins. Each revision overlaps
    // the previous one in time, so iterating from the end finds the most
    // refined text that still contains `now`.
    for (let i = subtitleBuffer.length - 1; i >= 0; i--) {
      const s = subtitleBuffer[i];
      if (s.start - SHOW_GRACE_BEFORE <= now && now <= s.end + SHOW_GRACE_AFTER) {
        return s;
      }
    }
    return null;
  }

  function tickOverlay() {
    if (!overlayText || !activeVideo) return;
    const now = activeVideo.currentTime;
    const active = pickActiveSubtitle(now);
    const next = active ? active.text : "";
    if (overlayText.textContent !== next) {
      overlayText.textContent = next;
      overlayText.style.opacity = next ? "1" : "0";
    }
  }
  setInterval(tickOverlay, 100);

  // ---------- backend session ----------------------------------------------

  function connectPort() {
    if (bgPort) return bgPort;
    bgPort = chrome.runtime.connect({ name: `subsync:${SESSION_ID}` });
    bgPort.onMessage.addListener((msg) => {
      if (msg.type === "subtitle") {
        log("subtitle:", msg.payload);
        receiveSubtitle(msg.payload);
      } else if (msg.type === "status") {
        // Could surface in popup
      }
    });
    bgPort.onDisconnect.addListener(() => {
      bgPort = null;
    });
    return bgPort;
  }

  function maybeStart() {
    if (sessionStarted) return;
    if (!activeVideo) {
      log("maybeStart: no <video> yet");
      return;
    }
    const url = pickBestUrl();
    if (!url) {
      log("maybeStart: no usable URL yet — candidates:", candidateUrls.map(c => c.url), "currentSrc:", activeVideo.currentSrc);
      return;
    }
    log("maybeStart: starting session with url=", url);
    sessionStarted = true;
    lastUrl = url;

    connectPort();
    chrome.runtime.sendMessage(
      {
        type: "subsync.start",
        sessionId: SESSION_ID,
        url,
        pageUrl: location.href,
        userAgent: navigator.userAgent,
        startTime: activeVideo.currentTime || 0,
      },
      (resp) => {
        if (chrome.runtime.lastError || !resp || !resp.ok) {
          console.warn("[SubSync] start failed:", chrome.runtime.lastError, resp);
          sessionStarted = false;
        }
      }
    );
  }

  function sendAction(action, extra = {}) {
    if (!sessionStarted) return;
    chrome.runtime.sendMessage({
      type: `subsync.${action}`,
      sessionId: SESSION_ID,
      ...extra,
    });
  }

  // Tear down on unload so the backend can free ffmpeg.
  window.addEventListener("beforeunload", () => {
    if (sessionStarted) {
      chrome.runtime.sendMessage({ type: "subsync.stop", sessionId: SESSION_ID });
    }
  });
})();
