# backend/main.py
import asyncio
import json
from pathlib import Path
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.middleware.cors import CORSMiddleware
from aiokafka import AIOKafkaConsumer
from contextlib import asynccontextmanager
import uvicorn
from analytics import compute_analytics

frontend_dir = Path(__file__).resolve().parents[1] / "frontend"

clients: list[WebSocket] = []
store=[]

async def kafka_consumer_loop():
    # Use AIOKafkaConsumer instead of KafkaConsumer
    consumer = AIOKafkaConsumer(
        "AppleStockData",
        bootstrap_servers="localhost:9092",
        value_deserializer=lambda m: json.loads(m.decode()),
        auto_offset_reset="earliest"
    )
    
    await consumer.start()
    try:
        # 'async for' allows the event loop to switch 
        # to other tasks while waiting for new messages
        async for msg in consumer:
            tick = msg.value
            print(f"Received tick: {tick}")
            store.append(tick)
            
            # Keep store size manageable
            if len(store) > 500:
                store.pop(0)

            analytics = compute_analytics(store)
            payload = json.dumps({**tick, **analytics})

            # Broadcast logic
            if clients:
                await asyncio.gather(
                    *[ws.send_text(payload) for ws in clients],
                    return_exceptions=True
                )
    except asyncio.CancelledError:
        print("Kafka consumer shutting down...")  # ← handle gracefully
        raise                                     # ← re-raise so the task ends properly
    finally:
        await consumer.stop()                     # ← always runs, cleans up connection
        print("Kafka consumer stopped.")

@asynccontextmanager
async def lifespan(app: FastAPI):
    task = asyncio.create_task(kafka_consumer_loop())  # ← hold the reference
    yield
    task.cancel()                                       # ← cancel on shutdown
    try:
        await task                                      # ← wait for cleanup to finish
    except asyncio.CancelledError:
        pass  

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://127.0.0.1:5500",
        "http://localhost:5500",
        "http://localhost:8000",
        "http://127.0.0.1:8001",
        "http://localhost:8001",
        "null",
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket): 
    await ws.accept()
    clients.append(ws)
    try:
        while True:
            await ws.receive_text()  # keep-alive
    except WebSocketDisconnect:
        clients.remove(ws)

@app.get("/history")
def history():
    if len(store) > 100:
        return store[-100:]
    return store

frontend_app = FastAPI()

@frontend_app.get("/")
def serve_index():
    return FileResponse(frontend_dir / "index.html")

async def run_servers():
    backend_config = uvicorn.Config(app, host="0.0.0.0", port=8000, log_level="info")
    frontend_config = uvicorn.Config(frontend_app, host="0.0.0.0", port=8001, log_level="info")
    backend_server = uvicorn.Server(backend_config)
    frontend_server = uvicorn.Server(frontend_config)
    await asyncio.gather(
        backend_server.serve(),
        frontend_server.serve(),
    )

if __name__ == "__main__":
    asyncio.run(run_servers())