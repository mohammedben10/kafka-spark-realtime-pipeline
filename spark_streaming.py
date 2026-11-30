"""Spark Structured Streaming: Kafka `orders` topic -> windowed revenue.

Reads JSON order events, applies a 30s watermark and 1-minute tumbling window,
and writes the aggregation to the console and to parquet.

Requires the Kafka connector, supplied by spark-submit --packages
(see docker-compose.yaml, profile "streaming").

Run: docker compose --profile streaming up spark-streaming
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

import config

ORDER_SCHEMA = StructType(
    [
        StructField("order_id", IntegerType()),
        StructField("product", StringType()),
        StructField("category", StringType()),
        StructField("region", StringType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price", DoubleType()),
        StructField("amount", DoubleType()),
        StructField("ts", TimestampType()),
    ]
)


def main() -> int:
    spark = (
        SparkSession.builder.appName("orders-streaming-analytics")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", config.ORDERS_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    orders = (
        raw.select(F.from_json(F.col("value").cast("string"), ORDER_SCHEMA).alias("o"))
        .select("o.*")
        .withWatermark("ts", "30 seconds")
    )

    revenue = (
        orders.groupBy(F.window("ts", "1 minute"), "category")
        .agg(
            F.round(F.sum("amount"), 2).alias("revenue"),
            F.count("*").alias("orders"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "category",
            "revenue",
            "orders",
        )
    )

    console = (
        revenue.writeStream.outputMode("update")
        .format("console")
        .option("truncate", False)
        .trigger(processingTime="10 seconds")
        .start()
    )

    parquet = (
        revenue.writeStream.outputMode("append")
        .format("parquet")
        .option("path", f"{config.OUTPUT_DIR}/streaming_revenue")
        .option("checkpointLocation", f"{config.OUTPUT_DIR}/_checkpoints/revenue")
        .trigger(processingTime="10 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()
    console.stop()
    parquet.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
