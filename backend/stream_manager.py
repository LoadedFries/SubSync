"""
Per-session ffmpeg audio extractor.

Each session owns one ffmpeg subprocess that pulls from the source URL
(HLS playlist or raw video file), seeks to the requested start time, and
emits raw 16kHz mono PCM (s16le) on stdout. A background reader thread
converts the PCM to float32 and pushes it into an asyncio.Queue for the
transcriber loop.

Seek / pause / resume are implemented by killing and restarting ffmpeg
at a new offset — for live transcription this is simpler and cheaper
than trying to keep one long-lived process in sync.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shlex
import signal
import subprocess
import threading
from dataclasses import dataclass, field
from typing import Dict, Optional

import numpy as np

log = logging.getLogger("subsync.stream")

SAMPLE_RATE = 16000
CHANNELS = 1
BYTES_PER_SAMPLE = 2  # s16le
CHUNK_SECONDS = 2.0
CHUNK_BYTES = int(SAMPLE_RATE * CHUNK_SECONDS) * CHANNELS * BYTES_PER_SAMPLE


@dataclass
class StreamConfig:
    url: Optional[str] = None
    headers: Dict[str, str] = field(default_factory=dict)
    start_time: float = 0.0
    # "url"   — ffmpeg fetches the URL itself (default)
    # "stdin" — extension feeds raw .ts bytes over /session/feed
    mode: str = "url"


class FFmpegStream:
    """Wraps one ffmpeg subprocess emitting PCM into an asyncio queue."""

    def __init__(self, config: StreamConfig, loop: asyncio.AbstractEventLoop) -> None:
        self.config = config
        self.loop = loop
        self.queue: asyncio.Queue[Optional[np.ndarray]] = asyncio.Queue(maxsize=64)
        self.proc: Optional[subprocess.Popen] = None
        self._reader_thread: Optional[threading.Thread] = None
        self._stop = threading.Event()

    def _build_command(self) -> list[str]:
        cmd: list[str] = [
            "ffmpeg", "-hide_banner",
            "-loglevel", os.environ.get("FFMPEG_LOGLEVEL", "info"),
            "-nostdin",
        ]

        if self.config.mode == "stdin":
            # Demux concatenated MPEG-TS segments piped from the extension.
            cmd += ["-f", "mpegts", "-i", "pipe:0"]
        else:
            h = {k.lower(): v for k, v in self.config.headers.items()}
            user_agent = h.pop("user-agent", None)
            referer = h.pop("referer", None)
            h.setdefault("accept", "*/*")
            h.setdefault("accept-encoding", "identity")
            h.setdefault("sec-fetch-mode", "cors")
            h.setdefault("sec-fetch-site", "cross-site")
            h.setdefault("sec-fetch-dest", "empty")
            if user_agent:
                cmd += ["-user_agent", user_agent]
            if referer:
                cmd += ["-referer", referer]
            if h:
                joined = "".join(f"{k}: {v}\r\n" for k, v in h.items())
                cmd += ["-headers", joined]
            cmd += [
                "-reconnect", "1",
                "-reconnect_streamed", "1",
                "-reconnect_delay_max", "5",
                "-multiple_requests", "1",
                "-rw_timeout", "15000000",
            ]
            if self.config.start_time > 0:
                cmd += ["-ss", f"{self.config.start_time:.3f}"]
            cmd += ["-i", self.config.url]

        # Mute video, pull audio, resample to 16kHz mono s16le on stdout.
        cmd += [
            "-vn",
            "-ac", str(CHANNELS),
            "-ar", str(SAMPLE_RATE),
            "-f", "s16le",
            "-acodec", "pcm_s16le",
            "pipe:1",
        ]
        return cmd

    def start(self) -> None:
        cmd = self._build_command()
        log.info("ffmpeg start: %s", " ".join(shlex.quote(c) for c in cmd))
        self.proc = subprocess.Popen(
            cmd,
            stdin=subprocess.PIPE if self.config.mode == "stdin" else subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        self._reader_thread = threading.Thread(
            target=self._reader_loop, name="ffmpeg-reader", daemon=True
        )
        self._reader_thread.start()
        threading.Thread(
            target=self._stderr_drain, name="ffmpeg-stderr", daemon=True
        ).start()

    # Anything matching these in ffmpeg's stderr is surfaced at WARNING so
    # broken CDN responses or auth failures are visible without tailing
    # debug logs. Everything else is verbose ffmpeg progress noise.
    _STDERR_WARN_TOKENS = (
        "error", "failed", "403", "404",
        "forbidden", "not found", "denied", "invalid",
    )

    def _stderr_drain(self) -> None:
        assert self.proc and self.proc.stderr
        for line in self.proc.stderr:
            try:
                msg = line.decode(errors="replace").rstrip()
                if not msg:
                    continue
                if any(t in msg.lower() for t in self._STDERR_WARN_TOKENS):
                    log.warning("ffmpeg: %s", msg)
                else:
                    log.debug("ffmpeg: %s", msg)
            except Exception:
                pass

    def _reader_loop(self) -> None:
        """
        Coalesce ffmpeg's small stdout bursts into CHUNK_BYTES-sized chunks
        before handing them to the transcriber. Without this, each tiny burst
        triggers an expensive whisper call and the pipeline falls behind.
        """
        assert self.proc and self.proc.stdout
        accum = bytearray()
        try:
            while not self._stop.is_set():
                need = CHUNK_BYTES - len(accum)
                data = self.proc.stdout.read(need)
                if not data:
                    break
                accum += data
                if len(accum) < CHUNK_BYTES:
                    continue
                arr = np.frombuffer(bytes(accum), dtype=np.int16).astype(np.float32) / 32768.0
                accum.clear()
                fut = asyncio.run_coroutine_threadsafe(self.queue.put(arr), self.loop)
                try:
                    fut.result(timeout=10)
                except Exception:
                    break
            # Flush whatever's left so we don't drop the tail.
            if accum and not self._stop.is_set():
                if len(accum) % 2 == 1:
                    accum.pop()
                arr = np.frombuffer(bytes(accum), dtype=np.int16).astype(np.float32) / 32768.0
                fut = asyncio.run_coroutine_threadsafe(self.queue.put(arr), self.loop)
                try:
                    fut.result(timeout=10)
                except Exception:
                    pass
        except Exception as e:
            log.exception("ffmpeg reader crashed: %s", e)
        finally:
            asyncio.run_coroutine_threadsafe(self.queue.put(None), self.loop)

    def write(self, data: bytes) -> None:
        if not self.proc or not self.proc.stdin or self.proc.stdin.closed:
            return
        try:
            self.proc.stdin.write(data)
            self.proc.stdin.flush()
        except (BrokenPipeError, OSError) as e:
            log.warning("ffmpeg stdin closed: %s", e)

    def close_stdin(self) -> None:
        if self.proc and self.proc.stdin and not self.proc.stdin.closed:
            try:
                self.proc.stdin.close()
            except Exception:
                pass

    def stop(self) -> None:
        self._stop.set()
        self.close_stdin()
        if self.proc and self.proc.poll() is None:
            try:
                self.proc.send_signal(signal.SIGTERM)
                try:
                    self.proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
            except ProcessLookupError:
                pass
        self.proc = None
