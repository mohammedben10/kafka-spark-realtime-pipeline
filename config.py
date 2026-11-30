"""Shared configuration for the streaming demo (env-var driven)."""

import os

# Kafka
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ORDERS_TOPIC = os.getenv("KAFKA_ORDERS_TOPIC", "orders")
CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "orders-analytics")

# Producer behaviour
PRODUCE_INTERVAL_SECONDS = float(os.getenv("PRODUCE_INTERVAL_SECONDS", "0.5"))

# Spark / storage
DATA_DIR = os.getenv("DATA_DIR", "data")
SALES_CSV = os.getenv("SALES_CSV", f"{DATA_DIR}/sales.csv")
OUTPUT_DIR = os.getenv("OUTPUT_DIR", f"{DATA_DIR}/out")

# Demo catalogue (keeps generated events realistic without external data)
PRODUCTS = [
    ("Laptop Pro 14", "electronics", 1499.00),
    ("Noise-Cancel Headphones", "electronics", 299.00),
    ("Mechanical Keyboard", "electronics", 129.00),
    ("Standing Desk", "furniture", 649.00),
    ("Ergonomic Chair", "furniture", 429.00),
    ("Espresso Machine", "appliances", 899.00),
    ("Air Purifier", "appliances", 349.00),
    ("Yoga Mat", "sports", 39.00),
    ("Running Shoes", "sports", 119.00),
]

REGIONS = ["casablanca", "rabat", "marrakech", "tangier", "agadir"]
