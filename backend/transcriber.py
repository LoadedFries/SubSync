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
# Words whose end falls inside the last STABILITY_S of the buffer are
# withheld this cycle. The next window will see them again with more
# trailing context — letting whisper revise interpretation — before we
# finally emit them. Trades ~STABILITY_S of latency for no rewrites.
STABILITY_S = 1.5


@dataclass
class Segment:
    start: float  # seconds, absolute video timestamp
    end: float
    text: str
    # Per-word timestamps (start, end, text), absolute video time. The
    # frontend uses these to reveal words only as the playhead reaches them
    # so the overlay tracks audio instead of flashing the whole sentence up
    # front.
    words: List[tuple] = field(default_factory=list)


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
        self,
        state: SessionState,
        pcm: np.ndarray,
        language: str | None = None,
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

        # Normalize to Whisper's expected code. Google's "zh-CN" / "zh-TW"
        # collapse to "zh"; anything Whisper doesn't recognize triggers a
        # one-shot retry with auto-detect rather than crashing the worker.
        use_lang = language or self.language
        if use_lang:
            use_lang = use_lang.split("-")[0]
        transcribe_kwargs = dict(
            vad_filter=True,
            vad_parameters={
                "threshold": 0.25,           # default 0.5 — be more permissive
                "min_speech_duration_ms": 150,
                "min_silence_duration_ms": 500,
                "speech_pad_ms": 200,
            },
            beam_size=1,
            condition_on_previous_text=False,
            word_timestamps=True,
        )
        with self._lock:
            try:
                segments_iter, _info = self.model.transcribe(
                    state.buffer, language=use_lang, **transcribe_kwargs
                )
                raw = list(segments_iter)
            except ValueError as e:
                if use_lang is None:
                    raise
                log.warning(
                    "transcribe: language=%r rejected (%s) — retrying with auto-detect",
                    use_lang, e,
                )
                segments_iter, _info = self.model.transcribe(
                    state.buffer, language=None, **transcribe_kwargs
                )
                raw = list(segments_iter)
            log.info("transcribe: raw_segments=%d", len(raw))

        # Filter on the word level so we emit only words that are (a) not
        # already committed and (b) old enough that whisper won't revise
        # them next window. Then re-assemble per whisper-segment so the
        # frontend sees clean non-overlapping subtitles that advance forward.
        buffer_end_time = buffer_start_time + buffer_duration
        stable_cutoff = buffer_end_time - STABILITY_S
        committed: List[Segment] = []
        new_last_committed_end = state.last_committed_end
        total_words = 0
        kept_words_total = 0

        for seg in raw:
            words = getattr(seg, "words", None) or []
            total_words += len(words)
            kept: List[tuple[float, float, str]] = []
            for w in words:
                abs_word_start = buffer_start_time + w.start
                abs_word_end = buffer_start_time + w.end
                # Already committed in a prior window.
                if abs_word_end <= state.last_committed_end + 0.05:
                    continue
                # In the unstable tail — let the next window revise.
                if abs_word_end > stable_cutoff:
                    continue
                kept.append((abs_word_start, abs_word_end, w.word))
            if not kept:
                continue
            text = "".join(t for _, _, t in kept).strip()
            if not text:
                continue
            abs_start = kept[0][0]
            abs_end = kept[-1][1]
            committed.append(
                Segment(start=abs_start, end=abs_end, text=text, words=kept)
            )
            kept_words_total += len(kept)
            if abs_end > new_last_committed_end:
                new_last_committed_end = abs_end

        state.last_committed_end = new_last_committed_end

        if committed:
            log.info(
                "transcribe: words=%d kept=%d committed=%d last_end=%.2f",
                total_words, kept_words_total, len(committed), state.last_committed_end,
            )
        return committed
