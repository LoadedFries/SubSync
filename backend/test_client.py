import requests
import sys
import os

def format_timestamp(seconds: float) -> str:
    hours = int(seconds // 3600)
    minutes = int((seconds % 3600) // 60)
    secs = int(seconds % 60)
    millis = int((seconds - int(seconds)) * 1000)
    return f"{hours:02d}:{minutes:02d}:{secs:02d},{millis:03d}"

def generate_srt(segments: list, output_path: str):
    with open(output_path, "w", encoding="utf-8") as f:
        for i, segment in enumerate(segments, start=1):
            start = format_timestamp(segment["start"])
            end = format_timestamp(segment["end"])
            f.write(f"{i}\n{start} --> {end}\n{segment['text']}\n\n")

def test_transcription(audio_file_path):
    url = "http://localhost:8000/transcribe"
    print(f"Uploading {audio_file_path} to {url}...")
    
    with open(audio_file_path, "rb") as f:
        files = {"file": f}
        response = requests.post(url, files=files)
        
    if response.status_code == 200:
        import json
        transcription = response.json()["transcription"]
        print("Success!")
        print("Transcription:")
        print(json.dumps(transcription, indent=2))
        
        base_name = os.path.splitext(os.path.basename(audio_file_path))[0]
        srt_path = f"{base_name}.srt"
        generate_srt(transcription, srt_path)
        print(f"\nSubtitle file generated: {srt_path}")
    else:
        print(f"Error {response.status_code}: {response.text}")

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python test_client.py <audio_file_path>")
        sys.exit(1)
        
    test_transcription(sys.argv[1])
