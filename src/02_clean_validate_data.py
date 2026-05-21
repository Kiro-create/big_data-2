import importlib

from pyspark.sql.functions import (
    col,
    regexp_extract,
    when,
    percentile_approx,
)

config = importlib.import_module("00_config")


def main():
    config.ensure_output_dirs()

    spark = config.get_spark("02 Clean Validate Ecommerce Dataset")

    raw_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(config.DATASET_DIR))
    )

    print("\n=== RAW ROW COUNT ===")
    print(raw_df.count())

    print("\n=== RAW SCHEMA ===")
    raw_df.printSchema()

    print("\n=== PRODUCT METADATA SAMPLES ===")
    raw_df.select(
        config.COL_PRODUCT_ID,
        config.COL_PRODUCT_METADATA
    ).where(
        col(config.COL_PRODUCT_METADATA).isNotNull()
    ).show(30, truncate=False)

    # Keep only rows useful for the project.
    # Product-based tasks need product_id.
    cleaned_df = raw_df.filter(
        col(config.COL_TIMESTAMP).isNotNull()
        & col(config.COL_SESSION_ID).isNotNull()
        & col(config.COL_USER_ID).isNotNull()
        & col(config.COL_EVENT_TYPE).isin("view", "cart", "purchase")
        & col(config.COL_PRODUCT_ID).isNotNull()
    )

    # Extract category from messy JSON-like product_metadata.
    # Example seen:
    # "{""category"": ""Clothing""
    cleaned_df = cleaned_df.withColumn(
        "category",
        regexp_extract(
            col(config.COL_PRODUCT_METADATA),
            r'category""\s*:\s*""([^""]+)',
            1
        )
    )

    # If category cannot be extracted, mark it as Unknown.
    cleaned_df = cleaned_df.withColumn(
        "category",
        when(
            col("category").isNull() | (col("category") == ""),
            "Unknown"
        ).otherwise(col("category"))
    )

    # Extract customer tier from messy metadata.
    # In the raw CSV, tier appears in product_metadata because the metadata is messy.
    # But logically, Gold/Silver/Bronze/Platinum describe the customer, not the product.
    cleaned_df = cleaned_df.withColumn(
        "customer_tier",
        regexp_extract(
            col(config.COL_PRODUCT_METADATA),
            r'tier""\s*:\s*""([^""]+)',
            1
        )
    )

    # If customer_tier cannot be extracted, mark it as Unknown.
    cleaned_df = cleaned_df.withColumn(
        "customer_tier",
        when(
            col("customer_tier").isNull() | (col("customer_tier") == ""),
            "Unknown"
        ).otherwise(col("customer_tier"))
    )

    # Handle missing prices.
    # First, calculate a global median price as fallback.
    global_price_median = cleaned_df.approxQuantile(
        config.COL_PRICE,
        [0.5],
        0.01
    )[0]

    print(f"\n=== GLOBAL MEDIAN PRICE FALLBACK ===")
    print(global_price_median)

    # Then calculate median price per product_id.
    # This is better than using only global median because the same product may have known prices in other rows.
    product_price_medians = (
        cleaned_df
        .filter(col(config.COL_PRICE).isNotNull())
        .groupBy(config.COL_PRODUCT_ID)
        .agg(
            percentile_approx(
                config.COL_PRICE,
                0.5
            ).alias("product_median_price")
        )
    )

    # Fill null price:
    # 1. Keep original price if it exists.
    # 2. Use product-level median if available.
    # 3. Use global median as final fallback.
    cleaned_df = (
        cleaned_df
        .join(product_price_medians, on=config.COL_PRODUCT_ID, how="left")
        .withColumn(
            config.COL_PRICE,
            when(col(config.COL_PRICE).isNotNull(), col(config.COL_PRICE))
            .when(col("product_median_price").isNotNull(), col("product_median_price"))
            .otherwise(global_price_median)
        )
        .drop("product_median_price")
    )

    # Drop messy raw metadata columns after extracting useful clean fields.
    cleaned_df = cleaned_df.drop(
        config.COL_USER_METADATA,
        config.COL_PRODUCT_METADATA
    )

    print("\n=== CLEANED ROW COUNT ===")
    print(cleaned_df.count())

    print("\n=== CLEANED COLUMNS ===")
    for i, column_name in enumerate(cleaned_df.columns, start=1):
        print(f"{i}. {column_name}")

    print("\n=== CLEANED SCHEMA ===")
    cleaned_df.printSchema()

    print("\n=== EVENT TYPES AFTER CLEANING ===")
    (
        cleaned_df
        .groupBy(config.COL_EVENT_TYPE)
        .count()
        .orderBy("count", ascending=False)
        .show(truncate=False)
    )

    print("\n=== CATEGORY COUNTS ===")
    (
        cleaned_df
        .groupBy("category")
        .count()
        .orderBy("count", ascending=False)
        .show(50, truncate=False)
    )

    print("\n=== CUSTOMER TIER COUNTS ===")
    (
        cleaned_df
        .groupBy("customer_tier")
        .count()
        .orderBy("count", ascending=False)
        .show(50, truncate=False)
    )

    print("\n=== NULL COUNTS AFTER CLEANING ===")
    important_cols = [
        config.COL_TIMESTAMP,
        config.COL_SESSION_ID,
        config.COL_USER_ID,
        config.COL_EVENT_TYPE,
        config.COL_PRODUCT_ID,
        config.COL_PRICE,
        "category",
        "customer_tier",
    ]

    for col_name in important_cols:
        missing_count = cleaned_df.filter(col(col_name).isNull()).count()
        print(f"{col_name}: {missing_count}")

    print("\n=== CLEANED SAMPLE ===")
    cleaned_df.select(
        config.COL_TIMESTAMP,
        config.COL_SESSION_ID,
        config.COL_USER_ID,
        config.COL_EVENT_TYPE,
        config.COL_PRODUCT_ID,
        config.COL_PRICE,
        config.COL_REFERRER,
        "category",
        "customer_tier",
    ).show(30, truncate=False)

    # Save cleaned dataset for all next phases.
    print("\n=== WRITING CLEANED DATASET ===")
    (
        cleaned_df
        .write
        .mode("overwrite")
        .parquet(str(config.CLEANED_DIR))
    )

    print(f"Cleaned dataset saved to: {config.CLEANED_DIR}")

    spark.stop()


if __name__ == "__main__":
    main()