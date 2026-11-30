"""Generate a reproducible synthetic sales dataset for the Spark batch job.

Usage:
    python scripts/generate_sales.py --rows 50000
"""

import argparse
import csv
import random
import sys
from datetime import datetime, timedelta
from pathlib import Path

# Allow `python scripts/generate_sales.py` from the repo root
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate data/sales.csv")
    parser.add_argument("--rows", type=int, default=50_000)
    parser.add_argument("--out", default=config.SALES_CSV)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    random.seed(args.seed)
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    start = datetime(2026, 1, 1)
    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            ["order_id", "order_date", "region", "category", "product", "quantity", "sale_amount"]
        )
        for order_id in range(1, args.rows + 1):
            name, category, price = random.choice(config.PRODUCTS)
            quantity = random.randint(1, 3)
            writer.writerow(
                [
                    order_id,
                    (start + timedelta(minutes=random.randint(0, 525_600))).date().isoformat(),
                    random.choice(config.REGIONS),
                    category,
                    name,
                    quantity,
                    round(price * quantity, 2),
                ]
            )

    print(f"Wrote {args.rows:,} rows -> {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
