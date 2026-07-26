# backend/producer.py
import asyncio
import json
import os
from pathlib import Path

import pandas as pd
from aiokafka import AIOKafkaProducer


# -----------------------------------
# Topic + CSV configuration
# -----------------------------------
STOCK_CONFIGS = [
    {
        "topic": "AppleStockData",
        "csv_path": Path(r"..\data\stocks\AAPL.csv"),
        "checkpoint": ".apple_checkpoint",
    },
    {
        "topic": "NvidiaStockData",
        "csv_path": Path(r"..\\data\\stocks\\NVDA.csv"),
        "checkpoint": ".nvidia_checkpoint",
    },
]


# -----------------------------------
# Checkpoint helpers
# -----------------------------------
def load_checkpoint(checkpoint_file: str) -> str | None:
    if os.path.exists(checkpoint_file):
        with open(checkpoint_file) as f:
            return f.read().strip()
    return None


def save_checkpoint(checkpoint_file: str, date: str):
    with open(checkpoint_file, "w") as f:
        f.write(date)


# -----------------------------------
# Producer task for one stock/topic
# -----------------------------------
async def produce_stock_data(producer, topic, csv_path, checkpoint_file):
    df = pd.read_csv(csv_path)
    df = df.sort_values("Date").reset_index(drop=True)

    # Resume from checkpoint
    last_sent = load_checkpoint(checkpoint_file)

    if last_sent:
        df = df[df["Date"] > last_sent]
        print(f"[{topic}] Resuming after {last_sent}, {len(df)} rows remaining.")
    else:
        print(f"[{topic}] Starting fresh, {len(df)} rows to send.")

    if df.empty:
        print(f"[{topic}] Nothing to send.")
        return

    for _, row in df.iterrows():
        record = row.to_dict()

        await producer.send(
            topic,
            key=record["Date"].encode(),
            value=json.dumps(record).encode(),
        )

        save_checkpoint(checkpoint_file, record["Date"])

        print(f"[{topic}] Sent: {record['Date']}")

        await asyncio.sleep(1)


# -----------------------------------
# Main
# -----------------------------------
async def main():
    producer = AIOKafkaProducer(
        bootstrap_servers="localhost:9092",
        enable_idempotence=True,
    )

    await producer.start()

    try:
        tasks = [
            produce_stock_data(
                producer,
                config["topic"],
                config["csv_path"],
                config["checkpoint"],
            )
            for config in STOCK_CONFIGS
        ]

        # Run both producers concurrently
        await asyncio.gather(*tasks)

    finally:
        await producer.flush()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(main())