from confluent_kafka import Producer
import json
import time

producer = Producer({"bootstrap.servers": "localhost:9092"})

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery FAILED: {err}")
    else:
        print(f"Delivered to {msg.topic()} [{msg.partition()}]")

for i in range(5):
    order = {"order_id": i, "product": "Laptop", "amount": 999.99}
    producer.produce("orders", json.dumps(order).encode("utf-8"), callback=delivery_report)
    producer.poll(0)
    print(f"Sent: {order}")
    time.sleep(1)

producer.flush()