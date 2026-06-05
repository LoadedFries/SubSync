import wave
import struct
import math

def create_dummy_wav(filename="test.wav"):
    # Create a 1-second sine wave
    sample_rate = 16000
    duration = 1.0
    frequency = 440.0
    
    with wave.open(filename, 'w') as wav_file:
        wav_file.setnchannels(1) # mono
        wav_file.setsampwidth(2) # 2 bytes per sample
        wav_file.setframerate(sample_rate)
        
        for i in range(int(sample_rate * duration)):
            value = int(32767.0 * math.sin(2.0 * math.pi * frequency * i / sample_rate))
            data = struct.pack('<h', value)
            wav_file.writeframesraw(data)

if __name__ == "__main__":
    create_dummy_wav()
    print("Created test.wav")
