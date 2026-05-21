import importlib
import sys
from pathlib import Path

# Add the parent src folder to Python's import path
SRC_DIR = Path(__file__).resolve().parents[1]
sys.path.append(str(SRC_DIR))

config = importlib.import_module("00_config")


def main():
    spark = config.get_spark("List Dataset Columns")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(config.DATASET_DIR))
    )

    print("\n=== COLUMN NAMES ===")
    for i, column_name in enumerate(df.columns, start=1):
        print(f"{i}. {column_name}")

    print("\n=== SCHEMA ===")
    df.printSchema()

    spark.stop()


if __name__ == "__main__":
    main()