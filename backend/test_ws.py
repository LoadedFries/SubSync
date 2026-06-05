import asyncio
import websockets

async def test():
    try:
        async with websockets.connect("ws://127.0.0.1:8000/ws/stream") as websocket:
            print("Successfully connected!")
            await websocket.send("{\"type\": \"test\"}")
            print("Sent data!")
    except Exception as e:
        print(f"Failed: {e}")

asyncio.run(test())
