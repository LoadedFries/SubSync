import os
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

    def transcribe(self, audio_path: str) -> list:
        """
        Transcribe an audio file and return a list of segments with timestamps.
        """
        if not os.path.exists(audio_path):
            raise FileNotFoundError(f"Audio file not found: {audio_path}")

        segments, info = self.model.transcribe(audio_path, beam_size=5)
        
        # print("Detected language '%s' with probability %f" % (info.language, info.language_probability))
        
        transcription = []
        for segment in segments:
            transcription.append({
                "start": segment.start,
                "end": segment.end,
                "text": segment.text.strip()
            })
            
        return transcription

if __name__ == "__main__":
    # Simple test
    transcriber = AudioTranscriber("tiny")
    # You would need a real audio file here
    print("Transcriber ready.")
