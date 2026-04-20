import os
import time 
import pandas as pd
from kafka import KafkaProducer
from pathlib import Path

PATH=Path(r"..\data\stocks\AAPL.csv")

# Kafka Configuration
producer = KafkaProducer(bootstrap_servers=['localhost:9092'])

def load_stock_data(file_path):
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"File not found: {file_path}")
    
    try:
        data = pd.read_csv(file_path)
        return data
    except Exception as e:
        print(f"Error loading data from {file_path}: {e}")
        raise


def produce_stock_data(message, topic):
    producer.send(topic, value=message.encode('utf-8'))
    producer.flush()


if __name__ == "__main__":
    print("Starting Stock Data Producer...")
    index=0
    ticker="AAPL"  # Example ticker, update as needed
    file_path = PATH
    topic = ticker
    try:
        stock_data = load_stock_data(file_path)
    except Exception as e:
        print(f"Error loading stock data for {ticker}: {e}")
    
    while True:
        mod_index=index%len(stock_data)
        data=stock_data.iloc[mod_index]
        message = data.to_json()
        produce_stock_data(message, topic)
        time.sleep(1)  # Produce data every 1 seconds
        index += 1

    