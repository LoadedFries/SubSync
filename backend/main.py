"""
SubSync backend — FastAPI server.

Endpoints
---------
POST /session/start    — start (or restart) a transcription session
POST /session/seek     — restart ffmpeg at a new video timestamp
POST /session/pause    — pause transcription (kills ffmpeg, keeps state)
POST /session/resume   — resume from last known time
POST /session/stop     — tear down a session
GET  /session/stream   — SSE: emits subtitle segments as they're committed
GET  /health           — liveness

Sessions are keyed by a client-provided sessionId (the extension generates
one per video tab).
"""

from __future__ import annotations

import asyncio
import logging
import os
import re
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import numpy as np
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sse_starlette.sse import EventSourceResponse

# Load backend/.env so HOST/PORT/WHISPER_* etc. are picked up automatically.
# Shell env vars still win — dotenv only sets keys that aren't already set.
load_dotenv()

from deep_translator import GoogleTranslator

from hls_fetcher import HlsFetcher
from stream_manager import FFmpegStream, StreamConfig
from transcriber import SessionState, Transcriber

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("subsync.main")
ext_log = logging.getLogger("subsync.ext")


# --- request models ---------------------------------------------------------

class StartRequest(BaseModel):
    sessionId: str = Field(..., min_length=1)
    url: str
    headers: Dict[str, str] = Field(default_factory=dict)
    startTime: float = 0.0
    # "url"      — let ffmpeg's HTTP stack fetch the manifest + segments.
    # "py_fetch" — Python (httpx) fetches manifest + segments, pipes the
    #              raw MPEG-TS bytes into ffmpeg via stdin. Works on CDNs
    #              that reject ffmpeg's TLS/Range behavior.
    mode: str = "py_fetch"
    # ISO-639-1 source language hint for Whisper. None → auto-detect.
    sourceLanguage: Optional[str] = None
    # ISO-639-1 target language for GoogleTranslator. None / empty →
    # translation is skipped and original-language text is broadcast as-is.
    targetLanguage: Optional[str] = None


class SeekRequest(BaseModel):
    sessionId: str
    time: float
    # Optional language override — pipelines that restart on seek apply the
    # newest popup values so a lang change "takes effect on next seek".
    sourceLanguage: Optional[str] = None
    targetLanguage: Optional[str] = None


class SimpleSessionRequest(BaseModel):
    sessionId: str


# --- session bookkeeping ---------------------------------------------------

@dataclass
class Session:
    id: str
    url: str
    headers: Dict[str, str]
    state: SessionState
    mode: str = "py_fetch"
    stream: Optional[FFmpegStream] = None
    worker: Optional[asyncio.Task] = None
    fetcher: Optional[HlsFetcher] = None
    fetcher_task: Optional[asyncio.Task] = None
    # Fan-out: every connected SSE consumer registers its own queue here so
    # they each receive a copy of every subtitle. A shared single queue would
    # split events between consumers — typical symptom: the extension shows
    # nothing whenever curl/another tab is also reading /session/stream.
    subscribers: List[asyncio.Queue] = field(default_factory=list)
    paused: bool = False
    closed: bool = False
    current_time: float = 0.0
    # Liveness clock for the reaper. Bumped on subscriber connect, on every
    # SSE event yielded to a subscriber, and on subscriber disconnect.
    # Reaper destroys sessions where subscribers == [] AND now - this >
    # IDLE_TIMEOUT_S.
    last_active_at: float = field(default_factory=time.monotonic)
    # Per-session language config (chosen from the popup, ridden along on
    # /session/start). None on source = Whisper auto-detect; None / "" on
    # target = skip the translation hop entirely.
    source_language: Optional[str] = None
    target_language: Optional[str] = None
    # Running sentence buffer. The worker accumulates whisper Segments into
    # one display-ready sentence here; _flush_pending translates + broadcasts
    # it as a single SSE event when (a) the running sentence ends on
    # terminal punctuation, (b) the next chunk can't be merged in, or
    # (c) STALL_FLUSH_S elapses with no new chunk.
    pending_text: str = ""
    pending_start: float = 0.0
    pending_end: float = 0.0
    pending_words: List[Any] = field(default_factory=list)
    pending_updated_at: float = 0.0

    def broadcast(self, payload: Dict) -> None:
        for q in self.subscribers:
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                # Drop oldest for this consumer; don't penalize others.
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
                try:
                    q.put_nowait(payload)
                except asyncio.QueueFull:
                    pass


SESSIONS: Dict[str, Session] = {}
TRANSCRIBER: Optional[Transcriber] = None

# Reaper config. The reaper task walks SESSIONS every REAPER_INTERVAL_S
# seconds and destroys any session that has no SSE subscribers and hasn't
# seen activity for IDLE_TIMEOUT_S seconds. Catches tabs-closed-without-stop
# cases (MV3 service worker death, browser crash, force-quit) so abandoned
# pipelines don't keep hammering the CDN.
IDLE_TIMEOUT_S = 120.0
REAPER_INTERVAL_S = 30.0

# Sentence-merge knobs (moved here from the old content.js logic). Whisper
# emits small bites of new text per window; we glue them into sentences in
# the worker so each SSE event carries a finalized translation-ready unit.
MERGE_GAP_S = 1.2
MAX_SENTENCE_CHARS = 100
SENTENCE_END_RE = re.compile(r'[.!?]["\')\]]?\s*$')
# If no new whisper chunk shows up for this long, flush whatever's pending
# anyway — speaker probably paused, and we don't want the line stuck for
# minutes waiting for punctuation.
STALL_FLUSH_S = 2.0


# --- lifecycle --------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    global TRANSCRIBER
    model_size = os.environ.get("WHISPER_MODEL", "base")
    device = os.environ.get("WHISPER_DEVICE", "auto")
    compute = os.environ.get("WHISPER_COMPUTE", "auto")
    language = os.environ.get("WHISPER_LANGUAGE") or None
    TRANSCRIBER = Transcriber(
        model_size=model_size,
        device=device,
        compute_type=compute,
        language=language,
    )
    log.info("subsync ready")
    reaper_task = asyncio.create_task(_reaper_loop())
    try:
        yield
    finally:
        reaper_task.cancel()
        try:
            await reaper_task
        except (asyncio.CancelledError, Exception):
            pass
        # Shutdown: tear everything down
        for sid in list(SESSIONS.keys()):
            await _destroy_session(sid)


app = FastAPI(title="SubSync", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # local dev; extension origins vary
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


# --- internals --------------------------------------------------------------

def _translate_sync(text: str, src: Optional[str], tgt: str) -> str:
    """Blocking translate call. Run via asyncio.to_thread from async code."""
    return GoogleTranslator(source=src or "auto", target=tgt).translate(text)


async def _translate(text: str, src: Optional[str], tgt: Optional[str]) -> str:
    """Translate `text` from `src` (None → auto) into `tgt`.

    Returns `text` unchanged when the target is empty, when src == tgt, or
    when the translator call throws (network, rate-limit, lang unsupported).
    The fallback path keeps subtitles flowing even if translation breaks.
    """
    if not tgt:
        return text
    if src and src == tgt:
        return text
    if not text.strip():
        return text
    try:
        out = await asyncio.to_thread(_translate_sync, text, src, tgt)
        return out if isinstance(out, str) and out else text
    except Exception:
        log.exception("translate failed (src=%r tgt=%r): %r", src, tgt, text[:80])
        return text


async def _flush_pending(session: Session) -> None:
    """Translate and broadcast the running sentence, then clear it."""
    if not session.pending_text:
        return
    text = session.pending_text
    translated = await _translate(text, session.source_language, session.target_language)
    payload = {
        "start": round(session.pending_start, 3),
        "end": round(session.pending_end, 3),
        "text": translated,
        "words": [
            {
                "start": round(ws, 3),
                "end": round(we, 3),
                "text": wt,
            }
            for (ws, we, wt) in (session.pending_words or [])
        ],
    }
    session.broadcast(payload)
    session.pending_text = ""
    session.pending_start = 0.0
    session.pending_end = 0.0
    session.pending_words = []
    session.pending_updated_at = 0.0


async def _worker(session: Session) -> None:
    """Pull PCM chunks from the ffmpeg queue, feed whisper, push subtitles out."""
    assert TRANSCRIBER is not None
    log.info(
        "[%s] worker started base=%.3f src=%r tgt=%r",
        session.id, session.state.base_time,
        session.source_language, session.target_language,
    )
    # 30 s without any audio chunk means the pipeline is dead. We wake up
    # every STALL_FLUSH_S seconds to flush stale pending sentences though,
    # so the timeout is split into many small waits.
    NO_AUDIO_KILL_S = 30.0
    last_chunk_at = time.monotonic()
    try:
        while not session.closed:
            assert session.stream is not None
            try:
                chunk = await asyncio.wait_for(
                    session.stream.queue.get(), timeout=STALL_FLUSH_S
                )
            except asyncio.TimeoutError:
                # No new chunk arrived — flush anything pending so the user
                # sees the partial sentence instead of it sitting in limbo.
                if (
                    session.pending_text
                    and time.monotonic() - session.pending_updated_at >= STALL_FLUSH_S
                ):
                    await _flush_pending(session)
                if time.monotonic() - last_chunk_at > NO_AUDIO_KILL_S:
                    log.warning(
                        "[%s] no audio for %.0fs — ending",
                        session.id, NO_AUDIO_KILL_S,
                    )
                    break
                continue
            if chunk is None:
                log.info("[%s] ffmpeg eof", session.id)
                break
            last_chunk_at = time.monotonic()

            # Run whisper off the event loop — it's CPU-heavy.
            segments = await asyncio.to_thread(
                TRANSCRIBER.push_and_transcribe,
                session.state,
                chunk,
                session.source_language,
            )
            # Track approximate playback time for resume after pause.
            session.current_time = session.state.last_committed_end

            for seg in segments:
                seg_text = (seg.text or "").strip()
                if not seg_text:
                    continue
                gap = (
                    seg.start - session.pending_end
                    if session.pending_text else float("inf")
                )
                would_fit = (
                    bool(session.pending_text)
                    and len(session.pending_text) + 1 + len(seg_text) <= MAX_SENTENCE_CHARS
                )
                sentence_ended = bool(
                    session.pending_text
                    and SENTENCE_END_RE.search(session.pending_text)
                )
                can_extend = (
                    bool(session.pending_text)
                    and gap < MERGE_GAP_S
                    and would_fit
                    and not sentence_ended
                )
                if can_extend:
                    merged = (session.pending_text + " " + seg_text).strip()
                    session.pending_text = re.sub(r"\s+", " ", merged)
                    session.pending_end = seg.end
                    if seg.words:
                        session.pending_words.extend(seg.words)
                else:
                    if session.pending_text:
                        await _flush_pending(session)
                    session.pending_text = seg_text
                    session.pending_start = seg.start
                    session.pending_end = seg.end
                    session.pending_words = list(seg.words or [])
                session.pending_updated_at = time.monotonic()
                if SENTENCE_END_RE.search(session.pending_text):
                    await _flush_pending(session)
    except asyncio.CancelledError:
        log.info("[%s] worker cancelled", session.id)
        raise
    except Exception:
        log.exception("[%s] worker crashed", session.id)
    finally:
        log.info("[%s] worker exit (closed=%s)", session.id, session.closed)
        # Don't leave a half-formed sentence hanging on natural exit.
        try:
            await _flush_pending(session)
        except Exception:
            log.exception("[%s] final flush failed", session.id)
        # If we exited naturally (EOF, no-audio timeout, or crash), the
        # caller isn't going to tear us down — kill the pipeline ourselves
        # so the HLS fetcher stops eating bandwidth. _destroy_session sets
        # session.closed = True before cancelling, so we use that as the
        # signal that the canceller is already cleaning up.
        if not session.closed:
            session.closed = True
            try:
                await _teardown_pipeline(session)
            except Exception:
                log.exception("[%s] worker-exit teardown failed", session.id)
            # Make the dead session immediately reapable.
            session.last_active_at = 0.0


def _spawn_stream(session: Session, start_time: float) -> None:
    """(Re)start the audio pipeline for `session` at `start_time`.

    For mode="url"      → ffmpeg fetches the URL directly.
    For mode="py_fetch" → ffmpeg reads MPEG-TS bytes from stdin, and a
                          Python HlsFetcher feeds them in.
    Caller must stop the old stream + fetcher before calling.
    """
    assert TRANSCRIBER is not None
    loop = asyncio.get_event_loop()

    if session.mode == "py_fetch":
        cfg = StreamConfig(mode="stdin")
        session.stream = FFmpegStream(cfg, loop)
        session.stream.start()

        stream_ref = session.stream

        def _write(data: bytes) -> None:
            if stream_ref:
                stream_ref.write(data)

        def _on_done() -> None:
            if stream_ref:
                stream_ref.close_stdin()

        session.fetcher = HlsFetcher(
            url=session.url,
            headers=session.headers,
            start_time=start_time,
            write_bytes=_write,
            on_done=_on_done,
        )
        session.fetcher_task = asyncio.create_task(session.fetcher.run())
    else:
        cfg = StreamConfig(
            url=session.url, headers=session.headers, start_time=start_time, mode="url"
        )
        session.stream = FFmpegStream(cfg, loop)
        session.stream.start()

    TRANSCRIBER.reset_session(session.state, base_time=start_time)
    session.current_time = start_time


async def _teardown_pipeline(session: Session) -> None:
    """Stop the fetcher + ffmpeg for `session` (idempotent)."""
    if session.fetcher:
        session.fetcher.stop()
    if session.fetcher_task:
        session.fetcher_task.cancel()
        try:
            await session.fetcher_task
        except (asyncio.CancelledError, Exception):
            pass
        session.fetcher_task = None
    session.fetcher = None
    if session.stream:
        session.stream.stop()
        session.stream = None


async def _destroy_session(session_id: str) -> None:
    session = SESSIONS.pop(session_id, None)
    if not session:
        return
    session.closed = True
    await _teardown_pipeline(session)
    if session.worker:
        session.worker.cancel()
        try:
            await session.worker
        except (asyncio.CancelledError, Exception):
            pass
    # Tell each connected SSE consumer to close cleanly.
    session.broadcast({"_eof": True})


async def _reaper_loop() -> None:
    """Destroy sessions that have no live SSE consumers and have been idle
    longer than IDLE_TIMEOUT_S. This is the safety net for tabs closed
    without /session/stop being delivered."""
    log.info(
        "reaper started interval=%.0fs idle_timeout=%.0fs",
        REAPER_INTERVAL_S, IDLE_TIMEOUT_S,
    )
    try:
        while True:
            await asyncio.sleep(REAPER_INTERVAL_S)
            now = time.monotonic()
            victims = []
            for sid, sess in SESSIONS.items():
                if sess.subscribers:
                    continue
                idle = now - sess.last_active_at
                if idle > IDLE_TIMEOUT_S:
                    victims.append((sid, idle))
            for sid, idle in victims:
                log.info("[%s] reaping idle session (idle=%.0fs)", sid, idle)
                try:
                    await _destroy_session(sid)
                except Exception:
                    log.exception("[%s] reap failed", sid)
    except asyncio.CancelledError:
        log.info("reaper stopped")
        raise


# --- endpoints --------------------------------------------------------------

@app.get("/health")
async def health():
    return {"ok": True, "sessions": len(SESSIONS)}


@app.post("/debug/log")
async def debug_log(request: Request):
    """Sink for extension-side debug events so the backend stdout becomes a
    single unified log stream (extension + backend). The extension's `dbg()`
    helper posts JSON like {tag, frame, ...rest}.
    """
    try:
        body = await request.json()
    except Exception:
        body = {}
    tag = body.pop("tag", "?")
    frame = body.pop("frame", "")
    if frame and len(frame) > 80:
        frame = frame[:77] + "..."
    ext_log.info("%-14s %s %s", tag, frame, body)
    return {"ok": True}


@app.post("/debug/probe")
async def debug_probe(req: StartRequest):
    """
    Fetch the m3u8 (and its first segment) with the supplied headers and
    report HTTP status + first KB. Useful for diagnosing CDN rejections
    without spinning up ffmpeg.
    """
    import urllib.request
    import urllib.error
    import re as _re

    def _fetch(url: str, headers: Dict[str, str]) -> Dict:
        try:
            r = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(r, timeout=10) as resp:
                body = resp.read(4096)
                return {
                    "url": url,
                    "status": resp.status,
                    "headers": dict(resp.headers),
                    "len_first_4k": len(body),
                    "head_preview": body[:512].decode("utf-8", "replace"),
                }
        except urllib.error.HTTPError as e:
            try:
                body = e.read(512).decode("utf-8", "replace")
            except Exception:
                body = ""
            return {"url": url, "status": e.code, "error": str(e), "head_preview": body}
        except Exception as e:
            return {"url": url, "error": f"{type(e).__name__}: {e}"}

    manifest = _fetch(req.url, req.headers)
    seg_result = None
    body = manifest.get("head_preview", "")
    if "#EXTM3U" in body:
        # Find first segment line (non-#-prefixed)
        seg_line = next(
            (
                l.strip()
                for l in body.splitlines()
                if l.strip() and not l.startswith("#")
            ),
            None,
        )
        if seg_line:
            from urllib.parse import urljoin
            seg_url = urljoin(req.url, seg_line)
            seg_result = _fetch(seg_url, req.headers)
    return {"manifest": manifest, "first_segment": seg_result}


@app.post("/session/start")
async def session_start(req: StartRequest):
    if TRANSCRIBER is None:
        raise HTTPException(503, "model not ready")

    # One session per user, period. Any existing session — same id or not —
    # gets torn down before we spawn the new one. Multi-frame players (HLS
    # iframes, ad slots that remount the player) used to leak siblings here;
    # this is the hard guarantee against zombies the user asked for.
    for sid in list(SESSIONS.keys()):
        log.info("[%s] destroying prior session for single-session policy", sid)
        await _destroy_session(sid)

    session = Session(
        id=req.sessionId,
        url=req.url,
        headers=req.headers,
        state=SessionState(base_time=req.startTime),
        mode=req.mode,
        source_language=req.sourceLanguage or None,
        target_language=req.targetLanguage or None,
    )
    SESSIONS[req.sessionId] = session

    _spawn_stream(session, req.startTime)
    session.worker = asyncio.create_task(_worker(session))
    return {"ok": True, "sessionId": session.id, "mode": session.mode}


@app.post("/session/seek")
async def session_seek(req: SeekRequest):
    session = SESSIONS.get(req.sessionId)
    if not session:
        raise HTTPException(404, "no such session")
    # Discard anything mid-translation from the previous run — the langs
    # might have just changed and the pending sentence belongs to the old
    # pipeline anyway.
    session.pending_text = ""
    session.pending_start = 0.0
    session.pending_end = 0.0
    session.pending_words = []
    session.pending_updated_at = 0.0
    # Pick up the latest popup selections so a lang change takes effect now.
    session.source_language = req.sourceLanguage or None
    session.target_language = req.targetLanguage or None
    await _teardown_pipeline(session)
    if session.worker:
        session.worker.cancel()
        try:
            await session.worker
        except (asyncio.CancelledError, Exception):
            pass
    session.closed = False
    _spawn_stream(session, req.time)
    session.worker = asyncio.create_task(_worker(session))
    return {"ok": True, "time": req.time}


@app.post("/session/pause")
async def session_pause(req: SimpleSessionRequest):
    session = SESSIONS.get(req.sessionId)
    if not session:
        raise HTTPException(404, "no such session")
    if session.paused:
        return {"ok": True, "paused": True}
    session.paused = True
    await _teardown_pipeline(session)
    if session.worker:
        session.worker.cancel()
        try:
            await session.worker
        except (asyncio.CancelledError, Exception):
            pass
        session.worker = None
    return {"ok": True, "paused": True, "time": session.current_time}


@app.post("/session/resume")
async def session_resume(req: SimpleSessionRequest):
    session = SESSIONS.get(req.sessionId)
    if not session:
        raise HTTPException(404, "no such session")
    if not session.paused:
        return {"ok": True, "paused": False}
    session.paused = False
    session.closed = False
    _spawn_stream(session, session.current_time)
    session.worker = asyncio.create_task(_worker(session))
    return {"ok": True, "paused": False, "time": session.current_time}


@app.post("/session/stop")
async def session_stop(req: SimpleSessionRequest):
    await _destroy_session(req.sessionId)
    return {"ok": True}


@app.get("/session/stream")
async def session_stream(request: Request, sessionId: str):
    session = SESSIONS.get(sessionId)
    if not session:
        raise HTTPException(404, "no such session")

    queue: asyncio.Queue = asyncio.Queue(maxsize=256)
    session.subscribers.append(queue)
    session.last_active_at = time.monotonic()
    log.info("[%s] SSE subscribe (subscribers=%d)", session.id, len(session.subscribers))

    async def event_gen():
        try:
            yield {"event": "open", "data": "{}"}
            session.last_active_at = time.monotonic()
            while True:
                if await request.is_disconnected():
                    break
                try:
                    payload = await asyncio.wait_for(queue.get(), timeout=10.0)
                except asyncio.TimeoutError:
                    yield {"event": "ping", "data": "{}"}
                    session.last_active_at = time.monotonic()
                    continue
                if isinstance(payload, dict) and payload.get("_eof"):
                    yield {"event": "end", "data": "{}"}
                    break
                import json
                yield {"event": "subtitle", "data": json.dumps(payload)}
                session.last_active_at = time.monotonic()
        finally:
            try:
                session.subscribers.remove(queue)
            except ValueError:
                pass
            # Subscriber gone — start the idle clock from now so the reaper
            # waits the full IDLE_TIMEOUT_S from disconnect (not from the
            # last yielded event) before destroying.
            session.last_active_at = time.monotonic()
            log.info(
                "[%s] SSE unsubscribe (subscribers=%d)",
                session.id, len(session.subscribers),
            )

    return EventSourceResponse(event_gen())


# --- admin / debug endpoints ----------------------------------------------

@app.get("/debug/sessions")
async def debug_sessions():
    """Snapshot of active sessions — handy for spotting zombies via curl."""
    now = time.monotonic()
    rows = []
    for sess in SESSIONS.values():
        url = sess.url or ""
        rows.append({
            "id": sess.id,
            "url": (url[:60] + "...") if len(url) > 63 else url,
            "paused": sess.paused,
            "closed": sess.closed,
            "subscribers": len(sess.subscribers),
            "idle_s": round(now - sess.last_active_at, 1),
            "current_time": round(sess.current_time, 2),
            "source_language": sess.source_language,
            "target_language": sess.target_language,
            "has_worker": sess.worker is not None and not sess.worker.done(),
            "has_stream": sess.stream is not None,
            "has_fetcher": sess.fetcher is not None,
        })
    return {"count": len(rows), "sessions": rows}


@app.post("/debug/cleanup")
async def debug_cleanup():
    """Nuke every session. Safety valve for when the reaper missed something."""
    sids = list(SESSIONS.keys())
    for sid in sids:
        try:
            await _destroy_session(sid)
        except Exception:
            log.exception("[%s] cleanup destroy failed", sid)
    return {"ok": True, "destroyed": sids}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host=os.environ.get("HOST", "127.0.0.1"),
        port=int(os.environ.get("PORT", "8765")),
        log_level=os.environ.get("LOG_LEVEL", "info").lower(),
    )
