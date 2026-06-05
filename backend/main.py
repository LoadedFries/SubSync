from fastapi import FastAPI, Request
from fastapi.responses import StreamingResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import asyncio
import json
import numpy as np
from loguru import logger

from transcriber import AudioTranscriber
from stream_manager import StreamManager

app = FastAPI(title="SubSync Backend")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

transcriber = AudioTranscriber(model_size="base")
subtitle_queue = asyncio.Queue()

stream_manager = None
transcription_task = None

audio_buffer = bytearray()
MAX_BUFFER_SIZE = 16000 * 2 * 5
CHUNK_SIZE = 4096

current_playback_time = 0.0
is_playing = False

class StreamRequest(BaseModel):
    url: str
    headers: dict
    pageUrl: str = ""

class PlaybackRequest(BaseModel):
    timestamp: float
    paused: bool
    playbackRate: float = 1.0

class SeekRequest(BaseModel):
    timestamp: float

async def read_audio_and_transcribe():
    global audio_buffer, current_playback_time
    while True:
        if stream_manager and stream_manager.process:
            chunk = await stream_manager.read_audio_chunk(CHUNK_SIZE)
            if not chunk:
                await asyncio.sleep(0.1)
                continue
                
            audio_buffer.extend(chunk)
            
            if len(audio_buffer) >= 16000 * 2 * 3:
                if len(audio_buffer) > MAX_BUFFER_SIZE:
                    audio_buffer = audio_buffer[-MAX_BUFFER_SIZE:]
                
                logger.debug(f"Processing audio buffer of size {len(audio_buffer)} bytes...")
                
                audio_np = np.frombuffer(audio_buffer, dtype=np.int16).astype(np.float32) / 32768.0
                
                try:
                    loop = asyncio.get_running_loop()
                    segments = await loop.run_in_executor(None, transcriber.transcribe, audio_np)
                    
                    if segments:
                        text = " ".join([seg['text'] for seg in segments])
                        logger.info(f"TRANSCRIBED: {text}")
                        
                        await subtitle_queue.put({
                            "type": "final",
                            "text": text,
                            "startTime": current_playback_time,
                            "endTime": current_playback_time + 3.0
                        })
                    else:
                        logger.debug("Whisper returned no text for this chunk.")
                except Exception as e:
                    logger.error(f"Transcription error: {e}")
                    
                audio_buffer = audio_buffer[len(audio_buffer)//2:]
                current_playback_time += 1.5 
        else:
            await asyncio.sleep(0.5)

@app.post("/api/stream")
async def handle_stream(req: StreamRequest):
    global stream_manager, transcription_task
    logger.info(f"Stream discovered: {req.url}")
    
    if stream_manager:
        await stream_manager.stop_stream()
        
    stream_manager = StreamManager(manifest_url=req.url, headers=req.headers)
    logger.info(f"Automatically starting stream at {current_playback_time}")
    await stream_manager.start_stream(start_timestamp=current_playback_time)
    
    if not transcription_task or transcription_task.done():
        transcription_task = asyncio.create_task(read_audio_and_transcribe())
    return {"status": "ok"}

@app.post("/api/playback")
async def handle_playback(req: PlaybackRequest):
    global current_playback_time, is_playing, transcription_task
    current_playback_time = req.timestamp
    is_playing = not req.paused
    
    if is_playing and stream_manager and not stream_manager.process:
        logger.info(f"Playback resumed, starting stream at {req.timestamp}")
        await stream_manager.start_stream(start_timestamp=req.timestamp)
        if not transcription_task or transcription_task.done():
            transcription_task = asyncio.create_task(read_audio_and_transcribe())
    elif not is_playing and stream_manager and stream_manager.process:
        logger.info("Playback paused, stopping stream")
        await stream_manager.stop_stream()
        audio_buffer.clear()
    return {"status": "ok"}

@app.post("/api/seek")
async def handle_seek(req: SeekRequest):
    global current_playback_time
    current_playback_time = req.timestamp
    logger.info(f"Seek detected to {req.timestamp}")
    
    if stream_manager:
        audio_buffer.clear()
        await stream_manager.start_stream(start_timestamp=req.timestamp)
    return {"status": "ok"}

@app.get("/api/subtitles")
async def get_subtitles(request: Request):
    async def event_generator():
        while True:
            if await request.is_disconnected():
                break
            try:
                data = await asyncio.wait_for(subtitle_queue.get(), timeout=1.0)
                yield f"data: {json.dumps(data)}\n\n"
            except asyncio.TimeoutError:
                # Send keep-alive comment
                yield ": keep-alive\n\n"
    
    return StreamingResponse(event_generator(), media_type="text/event-stream")

@app.get("/")
def read_root():
    return {"message": "SubSync Backend API is running."}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
