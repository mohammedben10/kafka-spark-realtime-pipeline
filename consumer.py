from confluent_kafka import Consumer
import json

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "orders-consumer-group",
    "auto.offset.reset": "earliest"
})
consumer.subscribe(["orders"])

print("Listening for orders...")
while True:
    msg = consumer.poll(1.0)
    if msg is None:
        print(".", end="", flush=True)
        continue
    if msg.error():
        print(f"\nError: {msg.error()}")
        continue
    order = json.loads(msg.value().decode("utf-8"))
    print(f"\nReceived: {order}")