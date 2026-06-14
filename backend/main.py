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
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Dict, List, Optional

import numpy as np
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sse_starlette.sse import EventSourceResponse

# Load backend/.env so HOST/PORT/WHISPER_* etc. are picked up automatically.
# Shell env vars still win — dotenv only sets keys that aren't already set.
load_dotenv()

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


class SeekRequest(BaseModel):
    sessionId: str
    time: float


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

async def _worker(session: Session) -> None:
    """Pull PCM chunks from the ffmpeg queue, feed whisper, push subtitles out."""
    assert TRANSCRIBER is not None
    log.info("[%s] worker started base=%.3f", session.id, session.state.base_time)
    try:
        while not session.closed:
            assert session.stream is not None
            try:
                chunk = await asyncio.wait_for(session.stream.queue.get(), timeout=30.0)
            except asyncio.TimeoutError:
                log.warning("[%s] no audio for 30s — ending", session.id)
                break
            if chunk is None:
                log.info("[%s] ffmpeg eof", session.id)
                break

            # Run whisper off the event loop — it's CPU-heavy.
            segments = await asyncio.to_thread(
                TRANSCRIBER.push_and_transcribe, session.state, chunk
            )
            # Track approximate playback time for resume after pause.
            session.current_time = session.state.last_committed_end

            for seg in segments:
                payload = {
                    "start": round(seg.start, 3),
                    "end": round(seg.end, 3),
                    "text": seg.text,
                    "words": [
                        {
                            "start": round(ws, 3),
                            "end": round(we, 3),
                            "text": wt,
                        }
                        for (ws, we, wt) in (seg.words or [])
                    ],
                }
                session.broadcast(payload)
    except asyncio.CancelledError:
        log.info("[%s] worker cancelled", session.id)
        raise
    except Exception:
        log.exception("[%s] worker crashed", session.id)
    finally:
        log.info("[%s] worker exit (closed=%s)", session.id, session.closed)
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

    # If a session with this id already exists, tear it down first.
    if req.sessionId in SESSIONS:
        await _destroy_session(req.sessionId)

    session = Session(
        id=req.sessionId,
        url=req.url,
        headers=req.headers,
        state=SessionState(base_time=req.startTime),
        mode=req.mode,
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
