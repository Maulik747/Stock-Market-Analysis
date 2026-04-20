# backend/main.py
import asyncio, json
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from aiokafka import AIOKafkaConsumer
from contextlib import asynccontextmanager
from fastapi.middleware.cors import CORSMiddleware   

import uvicorn
from analytics import compute_analytics
#from .state import store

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
        "http://127.0.0.1:5500",   # VS Code Live Server
        "http://localhost:5500", 
        "http://localhost:8000",   # alternate Live Server origin
        "null",  # Allow file:// protocol (direct HTML file opening)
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
    if len(store)>100:
        return store[-100:]  # last 100 ticks for initial chart load
    return store


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8000)