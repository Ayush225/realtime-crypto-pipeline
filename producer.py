import time
import json
import requests
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print("Producer started — sending prices to Kafka every second...")
print("Press Ctrl+C to stop\n")

symbols = ["BTC-USD", "ETH-USD", "SOL-USD"]

while True:
    for symbol in symbols:
        try:
            url = f"https://api.coinbase.com/v2/prices/{symbol}/spot"
            response = requests.get(url, timeout=5)
            data = response.json()["data"]

            message = {
                "symbol": symbol.replace("-USD", ""),
                "price": float(data["amount"]),
                "currency": data["currency"],
                "timestamp": time.time()
            }

            producer.send("crypto-prices", value=message)
            print(f"Sent: {message['symbol']} = ${message['price']}")

        except Exception as e:
            print(f"Error fetching {symbol}: {e}")

    producer.flush()
    time.sleep(1)