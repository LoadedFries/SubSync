"""
Whisper-based streaming transcriber.

Holds a single shared WhisperModel instance and exposes a per-session
sliding-window transcribe call. The sliding window keeps ~6s of audio
context so word boundaries don't get cut between buffers.
"""

from __future__ import annotations

import logging
import threading
from dataclasses import dataclass, field
from typing import List

import numpy as np
from faster_whisper import WhisperModel

log = logging.getLogger("subsync.transcriber")

SAMPLE_RATE = 16000
WINDOW_SECONDS = 6.0
WINDOW_SAMPLES = int(SAMPLE_RATE * WINDOW_SECONDS)


@dataclass
class Segment:
    start: float  # seconds, absolute video timestamp
    end: float
    text: str


@dataclass
class SessionState:
    """Per-session rolling audio buffer + emitted-segment bookkeeping."""

    base_time: float = 0.0  # absolute video time at buffer[0]
    samples_consumed: int = 0  # samples already permanently rolled off
    buffer: np.ndarray = field(default_factory=lambda: np.zeros(0, dtype=np.float32))
    last_committed_end: float = 0.0  # absolute time of last committed segment


class Transcriber:
    """Thin wrapper around faster-whisper with per-session context."""

    def __init__(
        self,
        model_size: str = "base",
        device: str = "auto",
        compute_type: str = "auto",
        language: str | None = None,
    ) -> None:
        log.info("loading whisper model=%s device=%s compute=%s", model_size, device, compute_type)
        self.model = WhisperModel(model_size, device=device, compute_type=compute_type)
        self.language = language
        self._lock = threading.Lock()  # faster-whisper is not thread-safe across calls

    def reset_session(self, state: SessionState, base_time: float) -> None:
        state.base_time = base_time
        state.samples_consumed = 0
        state.buffer = np.zeros(0, dtype=np.float32)
        state.last_committed_end = base_time

    def push_and_transcribe(
        self, state: SessionState, pcm: np.ndarray
    ) -> List[Segment]:
        """
        Append `pcm` (float32, 16kHz mono) to the session buffer, run whisper on
        the rolling window, and return newly-committed segments.

        Strategy: keep last WINDOW_SECONDS of audio in the buffer. Run whisper on
        the whole window each call. Emit only segments that end before the last
        ~1s of the window (those are "stable") and that we haven't emitted yet.
        """
        if pcm.size == 0:
            return []

        state.buffer = np.concatenate([state.buffer, pcm])

        # Trim buffer to last WINDOW_SAMPLES
        if state.buffer.size > WINDOW_SAMPLES:
            drop = state.buffer.size - WINDOW_SAMPLES
            state.buffer = state.buffer[drop:]
            state.samples_consumed += drop

        buffer_start_time = state.base_time + state.samples_consumed / SAMPLE_RATE
        buffer_duration = state.buffer.size / SAMPLE_RATE

        # Need at least ~1.5s of audio to bother transcribing
        if buffer_duration < 1.5:
            return []

        # Diagnostic: audio level (RMS + peak). If RMS ~ 0 the stream is silent;
        # if RMS is healthy but VAD strips everything, the threshold is too high.
        rms = float(np.sqrt(np.mean(state.buffer ** 2)))
        peak = float(np.max(np.abs(state.buffer))) if state.buffer.size else 0.0
        log.info(
            "transcribe: dur=%.2fs rms=%.4f peak=%.4f base=%.2f",
            buffer_duration, rms, peak, buffer_start_time,
        )

        # If the buffer is essentially silent, skip whisper entirely.
        if rms < 0.0005:
            return []

        with self._lock:
            segments_iter, _info = self.model.transcribe(
                state.buffer,
                language=self.language,
                vad_filter=True,
                vad_parameters={
                    "threshold": 0.25,           # default 0.5 — be more permissive
                    "min_speech_duration_ms": 150,
                    "min_silence_duration_ms": 500,
                    "speech_pad_ms": 200,
                },
                beam_size=1,
                condition_on_previous_text=False,
                word_timestamps=False,
            )
            raw = list(segments_iter)
            log.info("transcribe: raw_segments=%d", len(raw))

        # Emit every segment that ends strictly after the last one we already
        # shipped. We deliberately drop the "leave the trailing second alone"
        # rule — during continuous dialogue every segment lives in that
        # trailing second, so the rule starved the output. Dedupe by absolute
        # end-time prevents replays when whisper sees the same speech across
        # overlapping windows.
        committed: List[Segment] = []
        for seg in raw:
            text = seg.text.strip()
            if not text:
                continue
            abs_start = buffer_start_time + seg.start
            abs_end = buffer_start_time + seg.end
            if abs_end <= state.last_committed_end + 0.05:
                continue
            committed.append(Segment(start=abs_start, end=abs_end, text=text))
            state.last_committed_end = abs_end

        if committed:
            log.info("transcribe: committed=%d", len(committed))
        return committed
