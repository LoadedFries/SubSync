import asyncio
import subprocess
import os
import signal
from loguru import logger

class StreamManager:
    def __init__(self, manifest_url: str, headers: dict):
        self.manifest_url = manifest_url
        self.headers = headers
        self.process = None
        self.output_buffer = None
        self._stop_event = asyncio.Event()

    async def start_stream(self, start_timestamp: float = 0.0):
        """
        Start ffmpeg process to extract audio from the manifest URL, starting from a given timestamp.
        """
        if self.process:
            await self.stop_stream()
            
        self._stop_event.clear()

        # Construct ffmpeg command
        # Read the stream, optionally seek, and output raw 16kHz mono s16le PCM audio
        cmd = [
            'ffmpeg',
            '-hide_banner',
            '-loglevel', 'error',
            '-headers', self._format_headers(self.headers)
        ]
        
        if start_timestamp > 0:
            cmd.extend(['-ss', str(start_timestamp)])
            
        cmd.extend([
            '-i', self.manifest_url,
            '-f', 's16le',
            '-ac', '1',
            '-ar', '16000',
            '-vn', # No video
            'pipe:1'
        ])
        
        logger.info(f"Starting ffmpeg with cmd: {' '.join(cmd)}")
        
        try:
            self.process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                preexec_fn=os.setsid # To allow killing process group
            )
            logger.info(f"FFmpeg started with PID {self.process.pid}")
            
            async def log_stderr():
                try:
                    while self.process and self.process.stderr:
                        line = await self.process.stderr.readline()
                        if not line:
                            break
                        logger.error(f"FFmpeg stderr: {line.decode().strip()}")
                except Exception as e:
                    pass
            asyncio.create_task(log_stderr())
            
        except Exception as e:
            logger.error(f"Failed to start FFmpeg: {e}")
            raise e

    def _format_headers(self, headers: dict) -> str:
        """Format headers for ffmpeg -headers argument"""
        formatted = ""
        for k, v in headers.items():
            if k.lower() in ['host', 'connection']: # skip some headers
                continue
            # FFmpeg does not natively decompress zstd over HTTP. If we forward the browser's 
            # Accept-Encoding (which includes zstd), the server returns zstd compressed bytes, 
            # causing FFmpeg to crash with "Invalid data found". We force gzip/deflate.
            if k.lower() == 'accept-encoding':
                formatted += f"Accept-Encoding: gzip, deflate\r\n"
                continue
                
            formatted += f"{k}: {v}\r\n"
        return formatted

    async def read_audio_chunk(self, chunk_size: int = 4096) -> bytes:
        """
        Read a chunk of audio from the ffmpeg stdout pipe.
        """
        if not self.process or not self.process.stdout:
            return b""
            
        if self._stop_event.is_set():
            return b""
            
        try:
            data = await self.process.stdout.read(chunk_size)
            return data
        except Exception as e:
            logger.error(f"Error reading from FFmpeg pipe: {e}")
            return b""

    async def stop_stream(self):
        """
        Stop the ffmpeg process.
        """
        self._stop_event.set()
        if self.process:
            logger.info("Stopping FFmpeg process...")
            try:
                # Kill process group
                os.killpg(os.getpgid(self.process.pid), signal.SIGTERM)
                await asyncio.wait_for(self.process.wait(), timeout=5.0)
            except Exception as e:
                logger.warning(f"Error stopping FFmpeg cleanly: {e}")
                try:
                    os.killpg(os.getpgid(self.process.pid), signal.SIGKILL)
                except Exception:
                    pass
            finally:
                self.process = None
                logger.info("FFmpeg process stopped.")
