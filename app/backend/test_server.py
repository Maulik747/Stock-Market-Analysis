from fastapi import FastAPI, WebSocket, WebSocketDisconnect
import uvicorn
import time
from datetime import datetime
import asyncio
app = FastAPI()

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            data = await websocket.receive_text()
            start_time = datetime.now().strftime("%H:%M:%S")
            # Simulate a long-running task without freezing the server
            # Use asyncio.sleep(), NOT time.sleep()
            await asyncio.sleep(3) 
            
            end_time = datetime.now().strftime("%H:%M:%S")
            
            response = f"Started at {start_time} | Finished at {end_time}: {data}"
            await websocket.send_text(response)
    except WebSocketDisconnect:
        print("Client disconnected")

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)