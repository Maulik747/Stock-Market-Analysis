# backend/producer.py
import asyncio, json, os
import pandas as pd
from aiokafka import AIOKafkaProducer
from pathlib import Path


TOPIC       = "AppleStockData"
CSV_PATH    = PATH=Path(r"..\data\stocks\AAPL.csv")
CHECKPOINT  = ".producer_checkpoint"   # stores last sent date

def load_checkpoint() -> str | None:
    if os.path.exists(CHECKPOINT):
        with open(CHECKPOINT) as f:
            return f.read().strip()
    return None

def save_checkpoint(date: str):
    with open(CHECKPOINT, "w") as f:
        f.write(date)

async def main():
    df = pd.read_csv(CSV_PATH)
    df = df.sort_values("Date").reset_index(drop=True)  # ensure order

    # Resume from last sent date
    last_sent = load_checkpoint()
    if last_sent:
        df = df[df["Date"] > last_sent]                 # skip already-sent rows
        print(f"Resuming from after {last_sent}, {len(df)} rows remaining.")
    else:
        print(f"Starting fresh, {len(df)} rows to send.")

    if df.empty:
        print("Nothing to send — all rows already produced.")
        return

    producer = AIOKafkaProducer(
        bootstrap_servers="localhost:9092",
        enable_idempotence=True,        # ← prevents broker-side duplicates
    )
    await producer.start()

    try:
        for _, row in df.iterrows():
            record = row.to_dict()
            await producer.send(
                TOPIC,
                key=record["Date"].encode(),            # ← dedupe key
                value=json.dumps(record).encode(),
            )
            save_checkpoint(record["Date"])             # ← save progress after each send
            print(f"Sent: {record['Date']}")
            await asyncio.sleep(1)
    finally:
        await producer.flush()
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(main())