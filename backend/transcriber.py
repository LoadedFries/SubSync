import os
import numpy as np
from faster_whisper import WhisperModel

class AudioTranscriber:
    def __init__(self, model_size="base", device="cpu", compute_type="int8"):
        """
        Initialize the faster-whisper model.
        - model_size: 'tiny', 'base', 'small', 'medium', 'large-v3'
        - device: 'cpu' or 'cuda'
        - compute_type: 'int8', 'float16', etc.
        """
        self.model_size = model_size
        self.device = device
        self.compute_type = compute_type
        print(f"Loading Whisper model '{model_size}' on {device}...")
        self.model = WhisperModel(self.model_size, device=self.device, compute_type=self.compute_type)
        print("Model loaded successfully.")

    def transcribe(self, audio_data) -> list:
        """
        Transcribe an audio chunk (numpy array or file path) and return a list of segments.
        """
        segments, info = self.model.transcribe(audio_data, beam_size=5, condition_on_previous_text=False)
        
        transcription = []
        for segment in segments:
            text = segment.text.strip()
            if text:
                transcription.append({
                    "start": segment.start,
                    "end": segment.end,
                    "text": text
                })
            
        return transcription

if __name__ == "__main__":
    # Simple test
    transcriber = AudioTranscriber("tiny")
    print("Transcriber ready.")
