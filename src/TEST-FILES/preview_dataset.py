import importlib
import sys
from pathlib import Path

# Add parent src folder so we can import 00_config.py
SRC_DIR = Path(__file__).resolve().parents[1]
sys.path.append(str(SRC_DIR))

config = importlib.import_module("00_config")


def main():
    spark = config.get_spark("Preview Dataset Rows")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(config.DATASET_DIR))
    )

    print("\n=== COLUMN NAMES ===")
    print(df.columns)

    print("\n=== FIRST 10 ROWS ===")
    df.show(30, truncate=False)

    print("\n=== SCHEMA ===")
    df.printSchema()

    spark.stop()


if __name__ == "__main__":
    main()