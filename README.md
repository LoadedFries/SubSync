# SubSync

Real-time AI subtitles for any web video. Local Whisper backend + browser extension.

## Architecture

```
┌──────────────────────┐         ┌──────────────────────────┐
│  Browser Extension   │         │   Local FastAPI Backend  │
│                      │         │                          │
│  content.js          │ HTTP    │  /session/start          │
│   - detects <video>  ├────────►│  /session/seek           │
│   - injects overlay  │         │  /session/pause          │
│                      │         │  /session/resume         │
│  inject.js (page)    │         │  /session/stop           │
│   - sniffs HLS/MP4   │         │                          │
│                      │  SSE    │  /session/stream  ────┐  │
│  background.js  ◄────┼─────────┤                       │  │
│   - captures headers │ subs    │  ┌─────────────────┐  │  │
│   - relays SSE       │         │  │ ffmpeg ─► PCM   │──┘  │
└──────────────────────┘         │  │   ▼             │     │
                                 │  │ faster-whisper  │     │
                                 │  └─────────────────┘     │
                                 └──────────────────────────┘
```

The extension's content script runs in every frame (including cross-origin
iframes via `all_frames` + `match_about_blank`). It watches `<video>`
elements, sniffs HLS/MP4 URLs from `fetch`/XHR via a page-world inject, and
sends the URL + the exact HTTP headers the browser used (User-Agent,
Referer, Origin, Cookie) to the backend.

The backend spawns `ffmpeg` with those headers, extracts 16kHz mono PCM,
feeds 2-second chunks to a `faster-whisper` model on a 6-second sliding
window, and streams committed subtitle segments back to the browser via SSE.

## Backend

Requires `ffmpeg` on `$PATH`.

```bash
cd backend
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python main.py
```

Env vars:

| Var | Default | Notes |
| --- | --- | --- |
| `HOST` | `127.0.0.1` | Bind address |
| `PORT` | `8765` | Bind port |
| `WHISPER_MODEL` | `base` | `tiny`, `base`, `small`, `medium`, `large-v3` |
| `WHISPER_DEVICE` | `auto` | `cpu`, `cuda`, `auto` |
| `WHISPER_COMPUTE` | `auto` | `int8`, `int8_float16`, `float16`, `float32` |
| `WHISPER_LANGUAGE` | _autodetect_ | e.g. `en`, `ja` |
| `LOG_LEVEL` | `INFO` |  |

For best latency on CPU: `WHISPER_MODEL=tiny WHISPER_COMPUTE=int8`.
For best quality on a GPU: `WHISPER_MODEL=large-v3 WHISPER_DEVICE=cuda WHISPER_COMPUTE=float16`.

## Extension

Chrome / Edge / Brave:

1. Visit `chrome://extensions`.
2. Toggle **Developer mode**.
3. Click **Load unpacked** and choose the `extension/` folder.

Firefox:

1. Visit `about:debugging#/runtime/this-firefox`.
2. Click **Load Temporary Add-on**, choose `extension/manifest.json`.

Then open any page with a video. The extension auto-detects the stream and
the subtitle overlay appears within ~2 seconds of playback starting.

## Wire protocol

### `POST /session/start`
```json
{ "sessionId": "string", "url": "https://…m3u8",
  "headers": {"User-Agent": "…", "Referer": "…", "Cookie": "…"},
  "startTime": 0.0 }
```

### `POST /session/seek`
```json
{ "sessionId": "string", "time": 123.45 }
```

### `POST /session/pause` / `resume` / `stop`
```json
{ "sessionId": "string" }
```

### `GET /session/stream?sessionId=…` (SSE)
```
event: subtitle
data: {"start": 12.34, "end": 14.10, "text": "Hello there."}

event: ping
data: {}
```

## Known limitations

- DRM-protected streams (Widevine, FairPlay, etc.) can't be transcribed —
  ffmpeg can't read the decrypted audio.
- Some sites rotate per-chunk auth tokens; the captured-header replay works
  in practice on Cloudflare-fronted HLS, but YMMV.
- The backend handles one session per `sessionId`. Open the same video
  twice and you'll restart the session.

## Layout

```
backend/
  main.py              FastAPI app + SSE
  transcriber.py       faster-whisper + sliding window
  stream_manager.py    ffmpeg subprocess + PCM queue
  requirements.txt
extension/
  manifest.json
  background.js        header capture, HTTP, SSE relay
  content.js           video detection, overlay
  inject.js            page-world media-URL sniffer
  overlay.css
  popup.html / popup.js
```
