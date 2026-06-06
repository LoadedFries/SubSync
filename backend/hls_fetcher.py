"""
HLS fetcher: pulls an m3u8 and its .ts segments using the headers the
extension captured from the browser, then writes raw MPEG-TS bytes into
a callback (typically ffmpeg's stdin).

Why this exists: ffmpeg's HTTP stack (libcurl/libavformat) trips many CDN
edges — sometimes TLS-fingerprint filtering, sometimes Range-request
weirdness, sometimes connection-reuse bugs. httpx with HTTP/2 and
browser-shaped headers gets through most of those, and we control retries
explicitly.
"""

from __future__ import annotations

import asyncio
import logging
import re
from typing import Awaitable, Callable, Dict, List, Optional, Tuple
from urllib.parse import urljoin

import httpx

log = logging.getLogger("subsync.hls")


def _browser_headers(extra: Dict[str, str]) -> Dict[str, str]:
    h = dict(extra)
    # Case-insensitive defaults
    lower = {k.lower() for k in h.keys()}
    if "accept" not in lower:
        h["Accept"] = "*/*"
    if "accept-encoding" not in lower:
        h["Accept-Encoding"] = "identity"
    if "sec-fetch-mode" not in lower:
        h["Sec-Fetch-Mode"] = "cors"
    if "sec-fetch-site" not in lower:
        h["Sec-Fetch-Site"] = "cross-site"
    if "sec-fetch-dest" not in lower:
        h["Sec-Fetch-Dest"] = "empty"
    return h


class HlsFetcher:
    """
    Owns one HLS session: fetch playlist → pick variant → stream segments.
    Output bytes are handed to `write_bytes` (sync; we offload to a thread
    so a slow consumer doesn't stall the event loop).
    """

    def __init__(
        self,
        url: str,
        headers: Dict[str, str],
        start_time: float,
        write_bytes: Callable[[bytes], None],
        on_done: Callable[[], None],
    ) -> None:
        self.url = url
        self.headers = headers
        self.start_time = start_time
        self.write_bytes = write_bytes
        self.on_done = on_done
        self._stop = asyncio.Event()

    def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        try:
            async with httpx.AsyncClient(
                http2=True,
                follow_redirects=True,
                timeout=httpx.Timeout(20.0, connect=10.0),
            ) as client:
                playlist_url = self.url
                playlist_text = await self._fetch_text(client, playlist_url)

                # Master playlist? Pick a variant.
                if "#EXT-X-STREAM-INF" in playlist_text:
                    variant_url = self._pick_variant(playlist_text, playlist_url)
                    log.info("hls: variant=%s", variant_url)
                    playlist_url = variant_url
                    playlist_text = await self._fetch_text(client, variant_url)

                if "#EXT-X-KEY" in playlist_text and "METHOD=NONE" not in playlist_text:
                    log.warning(
                        "hls: playlist appears AES-encrypted; transcription "
                        "will likely fail until key handling is implemented"
                    )

                segments = self._parse_segments(playlist_text, playlist_url)
                if not segments:
                    log.warning("hls: no segments in playlist")
                    return

                # Skip ahead to start_time (sum of EXTINF durations).
                cum = 0.0
                start_idx = 0
                for i, seg in enumerate(segments):
                    if cum + seg["duration"] > self.start_time:
                        start_idx = i
                        break
                    cum += seg["duration"]
                else:
                    start_idx = len(segments)

                log.info(
                    "hls: %d segments, start_idx=%d (t≈%.2fs, requested=%.2fs)",
                    len(segments), start_idx, cum, self.start_time,
                )

                for seg in segments[start_idx:]:
                    if self._stop.is_set():
                        log.info("hls: stop requested")
                        return
                    await self._stream_segment(client, seg["url"])

        except asyncio.CancelledError:
            log.info("hls: cancelled")
            raise
        except Exception as e:
            log.exception("hls fetcher crashed: %s", e)
        finally:
            try:
                self.on_done()
            except Exception:
                log.exception("on_done callback failed")

    async def _fetch_text(self, client: httpx.AsyncClient, url: str) -> str:
        r = await client.get(url, headers=_browser_headers(self.headers))
        log.info("hls: GET %s -> %d (%d bytes)", url, r.status_code, len(r.content))
        r.raise_for_status()
        return r.text

    async def _stream_segment(
        self, client: httpx.AsyncClient, url: str, retries: int = 2
    ) -> None:
        for attempt in range(retries + 1):
            if self._stop.is_set():
                return
            try:
                async with client.stream(
                    "GET", url, headers=_browser_headers(self.headers)
                ) as r:
                    if r.status_code != 200:
                        log.warning("hls: segment %s -> %d", url, r.status_code)
                        return
                    n = 0
                    async for chunk in r.aiter_bytes(chunk_size=65536):
                        if self._stop.is_set():
                            return
                        await asyncio.to_thread(self.write_bytes, chunk)
                        n += len(chunk)
                    log.debug("hls: segment ok %s (%d bytes)", url, n)
                return
            except (httpx.ReadError, httpx.RemoteProtocolError, httpx.ReadTimeout) as e:
                log.warning(
                    "hls: segment %s attempt %d/%d failed: %s",
                    url, attempt + 1, retries + 1, e,
                )
                await asyncio.sleep(0.3 * (attempt + 1))
            except Exception as e:
                log.warning("hls: segment %s failed: %s", url, e)
                return
        log.warning("hls: segment %s gave up after retries", url)

    # ------- playlist parsing -------

    @staticmethod
    def _pick_variant(master_text: str, base_url: str) -> str:
        """Pick the lowest-bandwidth variant — audio is enough."""
        lines = master_text.splitlines()
        variants: List[Tuple[int, str]] = []
        for i, line in enumerate(lines):
            if line.startswith("#EXT-X-STREAM-INF"):
                m = re.search(r"BANDWIDTH=(\d+)", line)
                bw = int(m.group(1)) if m else 0
                for j in range(i + 1, len(lines)):
                    cand = lines[j].strip()
                    if cand and not cand.startswith("#"):
                        variants.append((bw, urljoin(base_url, cand)))
                        break
        if not variants:
            raise ValueError("master playlist has no variants")
        variants.sort()
        return variants[0][1]

    @staticmethod
    def _parse_segments(text: str, base_url: str) -> List[Dict]:
        segs: List[Dict] = []
        cur_duration = 0.0
        for raw in text.splitlines():
            line = raw.strip()
            if line.startswith("#EXTINF:"):
                ds = line[len("#EXTINF:"):].split(",")[0]
                try:
                    cur_duration = float(ds)
                except ValueError:
                    cur_duration = 0.0
            elif line and not line.startswith("#"):
                segs.append(
                    {"url": urljoin(base_url, line), "duration": cur_duration}
                )
                cur_duration = 0.0
        return segs
