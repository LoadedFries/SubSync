# SubSync

Real-time AI subtitles — and on-the-fly translation — for any web video.
Local Whisper backend + browser extension.

## Architecture

```
┌──────────────────────┐         ┌──────────────────────────────┐
│  Browser Extension   │         │   Local FastAPI Backend      │
│                      │         │                              │
│  content.js          │ HTTP    │  /session/start              │
│   - detects <video>  ├────────►│  /session/seek               │
│   - injects overlay  │         │  /session/pause              │
│   - reads popup prefs│         │  /session/resume             │
│                      │         │  /session/stop               │
│  inject.js (page)    │         │                              │
│   - sniffs HLS/MP4   │         │  /session/stream  ───────┐   │
│                      │  SSE    │                          │   │
│  background.js  ◄────┼─────────┤  ┌────────────────────┐  │   │
│   - captures headers │ subs    │  │ ffmpeg ─► PCM      │──┘   │
│   - relays SSE       │         │  │   ▼                │      │
│                      │         │  │ faster-whisper     │      │
│  popup.html          │         │  │   ▼                │      │
│   - lang + delay     │         │  │ sentence merge     │      │
│                      │         │  │   ▼                │      │
│                      │         │  │ GoogleTranslator   │      │
└──────────────────────┘         │  └────────────────────┘      │
                                 └──────────────────────────────┘
```

The extension's content script runs in every frame (including cross-origin
iframes via `all_frames` + `match_about_blank`). It watches `<video>`
elements, sniffs HLS/MP4 URLs from `fetch`/XHR via a page-world inject, and
sends the URL + the exact HTTP headers the browser used (User-Agent,
Referer, Origin, Cookie) to the backend.

The backend spawns `ffmpeg` with those headers, extracts 16 kHz mono PCM,
feeds 2-second chunks to `faster-whisper` on a 6-second sliding window with
word-level stability filtering, accumulates words into finalized sentences
(merge-by-gap + punctuation-end + length cap), optionally pipes each
sentence through `deep-translator`'s `GoogleTranslator`, and ships the
result back to the browser via SSE.

## Backend

Requires `ffmpeg` on `$PATH`.

```bash
cd backend
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
python main.py
```

Env vars (also reads from `backend/.env`):

| Var | Default | Notes |
| --- | --- | --- |
| `HOST` | `127.0.0.1` | Bind address |
| `PORT` | `8765` | Bind port |
| `WHISPER_MODEL` | `base` | `tiny`, `base`, `small`, `medium`, `large-v3`, `turbo` |
| `WHISPER_DEVICE` | `auto` | `cpu`, `cuda`, `auto` |
| `WHISPER_COMPUTE` | `auto` | `int8`, `int8_float16`, `float16`, `float32` |
| `WHISPER_LANGUAGE` | _autodetect_ | Process-wide default; the popup's per-session pick overrides it |
| `LOG_LEVEL` | `INFO` | Set `DEBUG` for per-chunk transcribe stats + ffmpeg verbosity |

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
the subtitle overlay appears within ~2 seconds of playback starting. Drag
the subtitle pill vertically to reposition it; the offset persists per
origin.

### Popup controls

Click the toolbar icon for:

- **Content language** — Whisper's per-session source-language hint. Leave
  on _General (auto)_ to let Whisper detect it. ~110 languages listed.
- **Translate to** — runs every finalized sentence through GoogleTranslator
  before broadcasting. Leave on _Don't translate_ to ship original-language
  text. Same language list.
- **Subtitle delay (s)** — manual sync nudge. `+` shows the line later, `−`
  shows it earlier. Updates live (no seek required); persists across
  reloads. Use the `−`/`+` buttons for 0.5 s steps or type a number.

Language changes take effect on the next play / seek; subtitle delay
applies immediately.

## Wire protocol

### `POST /session/start`
```json
{
  "sessionId": "string",
  "url": "https://…m3u8",
  "headers": {"User-Agent": "…", "Referer": "…", "Cookie": "…"},
  "startTime": 0.0,
  "sourceLanguage": "es",
  "targetLanguage": "en"
}
```
`sourceLanguage` / `targetLanguage` are ISO-639-1 codes (Google's set —
`zh-CN`/`zh-TW` allowed). Either may be `null`: source `null` =
auto-detect, target `null` = skip translation. The backend strips region
suffixes (`zh-CN` → `zh`) for Whisper and falls back to auto-detect for
any code Whisper doesn't recognize.

Single-session policy: starting a new session destroys every existing
session on the backend, so a tab swap can't leak a previous pipeline.

### `POST /session/seek`
```json
{
  "sessionId": "string",
  "time": 123.45,
  "sourceLanguage": "es",
  "targetLanguage": "en"
}
```
Carrying the langs lets a popup change take effect on the next seek
without restarting the session.

### `POST /session/pause` / `resume` / `stop`
```json
{ "sessionId": "string" }
```

### `GET /session/stream?sessionId=…` (SSE)
```
event: subtitle
data: {
  "start": 12.34,
  "end":   14.10,
  "text":  "Hello there.",
  "words": [
    {"start": 12.34, "end": 12.78, "text": "Hello"},
    {"start": 12.79, "end": 14.10, "text": " there."}
  ]
}

event: ping
data: {}

event: end
data: {}
```

### Admin / debug endpoints

| Method | Path | Use |
| --- | --- | --- |
| `GET`  | `/health` | Liveness + active session count |
| `GET`  | `/debug/sessions` | Snapshot of every active session (id, langs, idle time, worker/stream/fetcher flags) |
| `POST` | `/debug/cleanup` | Destroy every session (safety valve) |
| `POST` | `/debug/probe` | Fetch the m3u8 + first segment with supplied headers, report HTTP status + first KB — diagnoses CDN rejections without ffmpeg |
| `POST` | `/debug/log` | Sink for extension-side debug events (only used when `DEBUG = true` in the extension) |

The backend also runs an idle reaper that destroys any session with no SSE
subscribers and >120 s idle, and tears the pipeline down inside the
worker's `finally` when it exits on EOF/no-audio.

## Debugging

By default both halves are quiet. To turn on extra logging:

- **Backend** — set `LOG_LEVEL=DEBUG` in `backend/.env` (or env). Surfaces
  per-chunk RMS/peak, ffmpeg stderr at debug level, etc.
- **Extension** — flip the `DEBUG` constant near the top of
  `extension/content.js` and `extension/background.js` to `true`. Each
  meaningful event is forwarded to the backend's `/debug/log`, so a single
  `tail -f` on the backend shows the combined extension + backend stream.

`console.warn` / `console.error` always fire for genuine failures (SSE
closed, port post failed, start failed, …) regardless of `DEBUG`.

## Known limitations

- DRM-protected streams (Widevine, FairPlay, etc.) can't be transcribed —
  ffmpeg can't read the decrypted audio.
- Some sites rotate per-chunk auth tokens; the captured-header replay
  works in practice on Cloudflare-fronted HLS, but YMMV.
- The translation hop uses GoogleTranslator's free endpoint — needs
  internet, can rate-limit on heavy use, and falls back to the original
  text on failure.

## Layout

```
backend/
  main.py              FastAPI app + worker + sentence merge + translation
  transcriber.py       faster-whisper sliding window + word-stability buffer
  stream_manager.py    ffmpeg subprocess + PCM queue
  hls_fetcher.py       httpx HLS fetcher (browser-shaped headers)
  requirements.txt
  .env                 HOST/PORT/WHISPER_* config
extension/
  manifest.json
  background.js        header capture, HTTP, SSE relay
  content.js           video detection, overlay, popup-prefs bridge
  inject.js            page-world media-URL sniffer
  overlay.css
  popup.html / popup.js  language picker + subtitle delay
```
