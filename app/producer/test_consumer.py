from kafka import KafkaConsumer
import json
from analytics import compute_analytics

store=[]


consumer = KafkaConsumer(
    "AAPL",
    bootstrap_servers="localhost:9092",
    value_deserializer=lambda m: json.loads(m.decode()),
    auto_offset_reset="earliest"
)
#loop = asyncio.get_event_loop()

for msg in consumer:
    tick = msg.value
    store.append(tick)                    # keep rolling window
    analytics = compute_analytics(store)

    print(analytics)