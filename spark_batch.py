"""Spark batch analytics over the generated sales dataset.

Demonstrates the DataFrame API: filter → groupBy → aggregate → parquet,
plus a look at the physical plan (shuffle behaviour).

Run locally:      python spark_batch.py
Run in container: docker compose --profile batch run --rm spark-batch
"""

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import config


def build_spark(app_name: str) -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        # Small local datasets: 4 shuffle partitions is plenty and far faster than 200
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )


def main() -> int:
    sales_csv = Path(config.SALES_CSV)
    if not sales_csv.exists():
        raise SystemExit(
            f"{sales_csv} not found. Generate it first:\n  python scripts/generate_sales.py"
        )

    spark = build_spark("sales-batch-analytics")
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.csv(str(sales_csv), header=True, inferSchema=True)
    print(f"Loaded {df.count():,} rows from {sales_csv}")

    # Revenue by region and category for high-value orders only
    summary = (
        df.filter(F.col("sale_amount") > 100)
        .groupBy("region", "category")
        .agg(
            F.round(F.sum("sale_amount"), 2).alias("revenue"),
            F.count("*").alias("orders"),
            F.round(F.avg("sale_amount"), 2).alias("avg_order_value"),
        )
        .orderBy(F.desc("revenue"))
    )

    summary.show(20, truncate=False)

    out_dir = str(Path(config.OUTPUT_DIR) / "batch_summary")
    summary.write.mode("overwrite").parquet(out_dir)
    print(f"Wrote parquet -> {out_dir}")

    print("\n--- physical plan (inspect the exchange/shuffle) ---")
    summary.explain(True)

    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
