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
  // Read-ahead: show the sentence 2 s before its first word is spoken so
  // the viewer can preview the line, like a real broadcast subtitle. The
  // trailing edge stays exact — line vanishes the instant the last word
  // ends.
  const SHOW_GRACE_BEFORE = 2.0;
  const SHOW_GRACE_AFTER = 0.0;

  // Sentence-merge knobs. The backend's stability-buffered transcriber
  // emits small bites of new text per window — to avoid the overlay
  // flickering through a few words at a time, we merge consecutive bites
  // whose gap is small enough to be part of the same utterance. Once the
  // running sentence gets too long, we force a cut so it doesn't grow
  // into an unreadable wall of text.
  const MERGE_GAP_S = 1.2;
  const MAX_SENTENCE_CHARS = 100;
  // If the running sentence already ends with a terminal punctuation mark,
  // start a new entry on the next chunk no matter how small the gap.
  const SENTENCE_END_RE = /[.!?]["')\]]?\s*$/;

  // ---- Skip-ahead with self-tuning seekOffset ------------------------------
  // When the user (or we) seek to video-time T, we don't ask the backend to
  // restart at T — we ask it to restart at T + seekOffset. While the pipeline
  // spins up (taking ~L wall-seconds), the video plays forward L video-seconds.
  // If seekOffset ≈ L, the first subtitle from the new pipeline lands exactly
  // when the video reaches that timestamp — in sync, no oscillation.
  //
  // The cost: we lose transcription of [T, T+seekOffset] on every restart,
  // which the UI couldn't have displayed in time anyway.
  //
  // seekOffset self-tunes: we measure wall-clock from "seek sent" → "first
  // sub arrives" and slide seekOffset toward that measurement. Persisted in
  // localStorage so subsequent sessions start pre-calibrated for this machine.
  const OFFSET_MIN_S = 0.0;
  const OFFSET_MAX_S = 20.0;              // sanity cap; bail-out for absurd offsets
  // Continuous lag tuning: every received subtitle is a sample of
  // (currentTime - sub.end). If positive, the sub landed past the playhead
  // and would be missed by the [start, end] display window — we under-
  // skipped. Bump seekOffset by α × lag (clamped, deadzoned, persisted)
  // so the *next* seek's pipeline starts further into the future.
  const OFFSET_LAG_DEADZONE_S = 0.5;
  const OFFSET_LAG_ALPHA = 0.3;
  const PLAYING_RESUME_COOLDOWN_MS = 1500; // gap between seek and "playing" — see playing handler
  // Versioned key — bumping this invalidates calibrations from an older
  // pipeline (e.g. before STABILITY_S was added) so the new pipeline
  // recalibrates from scratch instead of inheriting a too-small offset.
  const SEEK_OFFSET_STORAGE_KEY = "subsync.seekOffset.v2";
  let seekOffset = 6.0;                   // seed close to typical pipeline L
  try {
    const stored = parseFloat(localStorage.getItem(SEEK_OFFSET_STORAGE_KEY) || "");
    if (Number.isFinite(stored) && stored >= OFFSET_MIN_S && stored <= OFFSET_MAX_S) {
      seekOffset = stored;
    }
  } catch {}
  let lastRestartAt = 0;                  // performance.now() of last seek/start/resume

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

  // Forward debug events to backend /debug/log so backend stdout becomes a
  // single unified log stream. Non-blocking; failures swallowed silently.
  const BACKEND_DBG_URL = "http://127.0.0.1:8765/debug/log";
  function dbg(tag, extra) {
    try {
      fetch(BACKEND_DBG_URL, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ tag, frame: location.href, ...(extra || {}) }),
        keepalive: true,
        mode: "cors",
      }).catch(() => {});
    } catch {}
  }

  log("content script loaded", { frame: location.href, top: window === top });
  dbg("content_loaded", { top: window === top });

  // Bumped every time the backend pipeline is (re)spawned (start/seek/resume).
  // Lets the playing handler distinguish "resume from pause" from
  // "playing fires right after seeked".
  function markRestart(reason) {
    lastRestartAt = performance.now();
    if (reason) dbg("pipeline_restart", { reason, seekOffset });
  }

  // Add seekOffset, clamp at duration-1 for VOD. Live (duration=Infinity) or
  // pre-metadata (duration=NaN) just gets the raw addition — backend HLS
  // fetcher will surface any past-live-edge error.
  function computeTargetTime(rawTime) {
    const target = rawTime + seekOffset;
    const dur = activeVideo ? activeVideo.duration : NaN;
    if (Number.isFinite(dur) && dur > 0) {
      return Math.min(target, Math.max(rawTime, dur - 1));
    }
    return target;
  }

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
    dbg("candidate", { url, total: candidateUrls.length });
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

  // Walk the frame's document AND any open shadow roots. Players like JW,
  // Plyr, and some Shaka builds host the real <video> in a shadow tree, so
  // a flat document.querySelector("video") misses it and we never bind seek.
  function findAllVideos() {
    const results = [];
    const stack = [document];
    const seen = new Set();
    while (stack.length) {
      const root = stack.pop();
      if (!root || seen.has(root)) continue;
      seen.add(root);
      if (!root.querySelectorAll) continue;
      for (const v of root.querySelectorAll("video")) results.push(v);
      for (const el of root.querySelectorAll("*")) {
        if (el.shadowRoot) stack.push(el.shadowRoot);
      }
    }
    return results;
  }

  // Prefer the video that's actually playing; among the rest, pick the
  // largest visible one. Skip tiny elements (poster/preview tiles).
  function pickBestVideo(videos) {
    let best = null;
    let bestScore = -Infinity;
    for (const v of videos) {
      const r = v.getBoundingClientRect();
      if (r.width < 80 || r.height < 60) continue;
      const playingBonus = !v.paused && !v.ended && v.readyState >= 2 ? 1e9 : 0;
      const score = playingBonus + r.width * r.height;
      if (score > bestScore) { bestScore = score; best = v; }
    }
    return best;
  }

  function setActiveVideo(v) {
    if (!v || activeVideo === v) return;
    log("activeVideo set", { src: v.currentSrc, w: v.clientWidth, h: v.clientHeight });
    dbg("active_video", { src: v.currentSrc, w: v.clientWidth, h: v.clientHeight, paused: v.paused });
    activeVideo = v;
    attachOverlay(v);
    maybeStart();
  }

  function rescan() {
    const all = findAllVideos();
    for (const v of all) bindVideo(v);
    if (!activeVideo) {
      const best = pickBestVideo(all) || all[0];
      if (best) setActiveVideo(best);
    }
  }

  function bindVideo(v) {
    if (v.dataset.subsyncBound) return;
    v.dataset.subsyncBound = "1";
    log("video element bound", { src: v.currentSrc, readyState: v.readyState });
    dbg("bind_video", { src: v.currentSrc, readyState: v.readyState });

    // Debounce seek — Firefox often fires `seeked` twice back-to-back after
    // loadedmetadata, which would kill+restart ffmpeg twice and burn HLS tokens.
    let seekTimer = null;
    const debouncedSeek = () => {
      if (seekTimer) clearTimeout(seekTimer);
      seekTimer = setTimeout(() => {
        seekTimer = null;
        const raw = v.currentTime;
        const target = computeTargetTime(raw);
        log("seek → backend", { raw, target, seekOffset });
        dbg("seek_action", { raw, target, seekOffset });
        markRestart("user_seek");
        sendAction("seek", { time: target });
      }, 400);
    };

    // `playing` switches activeVideo to whatever the user is actually
    // watching. It fires on initial play, after pause/buffering, AND right
    // after a seek — so we gate the pipeline restart by checking the time
    // since the last restart. If a seek just restarted us, skip; otherwise
    // this is a genuine resume-from-pause and we want skip-ahead semantics.
    v.addEventListener("playing", () => {
      setActiveVideo(v);
      const sinceRestart = performance.now() - lastRestartAt;
      if (!sessionStarted || sinceRestart < PLAYING_RESUME_COOLDOWN_MS) return;
      const raw = v.currentTime;
      const target = computeTargetTime(raw);
      dbg("resume_via_seek", { raw, target, seekOffset, sinceRestart });
      markRestart("resume_via_seek");
      sendAction("seek", { time: target });
    });
    v.addEventListener("pause", () => {
      if (v === activeVideo) sendAction("pause");
    });
    // `seeking` fires before media repositions; drop the buffered subtitles
    // immediately so a stale line doesn't keep painting while the backend
    // respawns its pipeline (which takes a couple of seconds).
    v.addEventListener("seeking", () => {
      if (v !== activeVideo) return;
      log("seeking — clearing subtitle buffer");
      dbg("seeking", { time: v.currentTime });
      subtitleBuffer.length = 0;
      if (overlayText) {
        overlayText.textContent = "";
        overlayText.style.opacity = "0";
      }
    });
    v.addEventListener("seeked", () => {
      if (v !== activeVideo) return;
      debouncedSeek();
    });
    v.addEventListener("ended", () => {
      if (v === activeVideo) sendAction("stop");
    });
    v.addEventListener("loadedmetadata", () => {
      if (v === activeVideo) maybeStart();
    });

    if (v.currentSrc) addCandidate(v.currentSrc);

    if (!activeVideo) setActiveVideo(v);
  }

  const mo = new MutationObserver((muts) => {
    let needsRescan = false;
    for (const m of muts) {
      for (const n of m.addedNodes || []) {
        if (n.nodeType !== 1) continue;
        if (
          n.tagName === "VIDEO" ||
          (n.querySelector && n.querySelector("video")) ||
          n.shadowRoot
        ) {
          needsRescan = true;
        }
      }
    }
    if (needsRescan) rescan();
  });

  function startObserver() {
    if (!document.body) {
      document.addEventListener("DOMContentLoaded", startObserver, { once: true });
      return;
    }
    mo.observe(document.body, { childList: true, subtree: true });
    rescan();
    // Some players replace their <video> after first paint (quality switch,
    // ad slot, MSE remount). Re-scan a couple more times to catch them.
    setTimeout(rescan, 1000);
    setTimeout(rescan, 3000);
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
    const incomingText = payload.text.trim();
    if (!incomingText) return;
    const incomingWords = Array.isArray(payload.words) ? payload.words : [];
    const last = subtitleBuffer[subtitleBuffer.length - 1];
    const gap = last ? payload.start - last.end : Infinity;
    const wouldFit =
      last && last.text.length + 1 + incomingText.length <= MAX_SENTENCE_CHARS;
    const sentenceEnded = last && SENTENCE_END_RE.test(last.text);
    if (last && gap < MERGE_GAP_S && wouldFit && !sentenceEnded) {
      // Extend the running sentence in place.
      last.text = (last.text + " " + incomingText).replace(/\s+/g, " ");
      last.end = payload.end;
      if (incomingWords.length) {
        last.words = (last.words || []).concat(incomingWords);
      }
      dbg("sub_merge", { gap, len: last.text.length, end: last.end });
    } else {
      subtitleBuffer.push({
        start: payload.start,
        end: payload.end,
        text: incomingText,
        words: incomingWords.slice(),
      });
      dbg("sub_new", {
        reason: !last
          ? "first"
          : sentenceEnded
          ? "punct"
          : gap >= MERGE_GAP_S
          ? "gap"
          : "len_cap",
        gap,
        start: payload.start,
      });
    }
    // Per-sub lag tuning. If this sub's end is behind the playhead, the
    // current pipeline under-skipped — bump seekOffset by a fraction of
    // the lag so the next seek's pipeline starts that much further ahead.
    // Skip while paused (currentTime frozen, lag math is meaningless).
    if (activeVideo && !activeVideo.paused) {
      const lag = activeVideo.currentTime - payload.end;
      if (lag > OFFSET_LAG_DEADZONE_S) {
        let next = seekOffset + OFFSET_LAG_ALPHA * lag;
        if (next < OFFSET_MIN_S) next = OFFSET_MIN_S;
        if (next > OFFSET_MAX_S) next = OFFSET_MAX_S;
        const prev = seekOffset;
        seekOffset = next;
        try { localStorage.setItem(SEEK_OFFSET_STORAGE_KEY, String(seekOffset)); } catch {}
        dbg("seek_offset_lag_update", { lag, prev, next: seekOffset });
      }
    }
    dbg("sub_recv", {
      start: payload.start,
      end: payload.end,
      text: payload.text,
      now: activeVideo ? activeVideo.currentTime : null,
    });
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
      dbg("maybe_start_no_url", { candidates: candidateUrls.map(c => c.url), currentSrc: activeVideo.currentSrc });
      return;
    }
    const raw = activeVideo.currentTime || 0;
    const target = computeTargetTime(raw);
    log("maybeStart: starting session with url=", url, { raw, target, seekOffset });
    dbg("maybe_start", { url, raw, target, seekOffset });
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
        startTime: target,
      },
      (resp) => {
        if (chrome.runtime.lastError || !resp || !resp.ok) {
          console.warn("[SubSync] start failed:", chrome.runtime.lastError, resp);
          sessionStarted = false;
        } else {
          markRestart("session_start");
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
