import importlib

config = importlib.import_module("00_config")


def main():
    config.ensure_output_dirs()

    spark = config.get_spark("01 Inspect Ecommerce Dataset")

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(config.DATASET_DIR))
    )

    print("\n=== SCHEMA ===")
    df.printSchema()

    print("\n=== FIRST 20 ROWS ===")
    df.show(20, truncate=False)

    print("\n=== ROW COUNT ===")
    print(df.count())

    print("\n=== COLUMNS ===")
    print(df.columns)

    print("\n=== EVENT TYPES ===")
    df.groupBy(config.COL_EVENT_TYPE).count().orderBy("count", ascending=False).show(truncate=False)

    print("\n=== NULL COUNTS FOR IMPORTANT COLUMNS ===")
    important_cols = [
        config.COL_TIMESTAMP,
        config.COL_SESSION_ID,
        config.COL_USER_ID,
        config.COL_EVENT_TYPE,
        config.COL_PRODUCT_ID,
        config.COL_PRODUCT_METADATA,
    ]

    for col_name in important_cols:
        missing_count = df.filter(df[col_name].isNull()).count()
        print(f"{col_name}: {missing_count}")

    spark.stop()


if __name__ == "__main__":
    main()