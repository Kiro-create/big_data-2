import importlib

from pyspark.sql.functions import (
    col,
    lit,
    when,
    expr,
    transform,
)

config = importlib.import_module("00_config")


def main():
    config.ensure_output_dirs()

    spark = config.get_spark("07 Phase 3 Direct MongoDB Spark Connector")

    print("\n=== READING CLEANED DATASET ===")
    df = spark.read.parquet(str(config.CLEANED_DIR))

    print("\n=== TOTAL CLEANED ROWS ===")
    print(df.count())

    # Phase 3 needs cart and purchase events only.
    # We also remove Unknown/NULL categories because campaign logic depends on category matching.
    usable_events = df.filter(
        col(config.COL_USER_ID).isNotNull()
        & col(config.COL_SESSION_ID).isNotNull()
        & col(config.COL_PRODUCT_ID).isNotNull()
        & col(config.COL_EVENT_TYPE).isin("cart", "purchase")
        & col("category").isNotNull()
        & (~col("category").isin("Unknown", "NULL"))
    )

    print("\n=== CART/PURCHASE EVENTS WITH KNOWN CATEGORY ===")
    usable_events.groupBy(config.COL_EVENT_TYPE).count().show(truncate=False)

    print("\n=== KNOWN CATEGORY COUNTS USED IN PHASE 3 ===")
    (
        usable_events
        .groupBy("category")
        .count()
        .orderBy("count", ascending=False)
        .show(50, truncate=False)
    )

    cart_events = (
        usable_events
        .filter(col(config.COL_EVENT_TYPE) == "cart")
        .select(
            config.COL_USER_ID,
            config.COL_SESSION_ID,
            config.COL_PRODUCT_ID,
            config.COL_PRICE,
            "category",
            config.COL_TIMESTAMP,
        )
        .dropDuplicates([
            config.COL_USER_ID,
            config.COL_SESSION_ID,
            config.COL_PRODUCT_ID,
        ])
    )

    print("\n=== CART EVENTS COUNT WITH KNOWN CATEGORY ===")
    print(cart_events.count())

    purchase_events = (
        usable_events
        .filter(col(config.COL_EVENT_TYPE) == "purchase")
        .select(
            config.COL_USER_ID,
            config.COL_SESSION_ID,
            config.COL_PRODUCT_ID,
        )
        .dropDuplicates()
        .withColumn("purchased_flag", lit(1))
    )

    print("\n=== PURCHASE EVENTS COUNT WITH KNOWN CATEGORY ===")
    print(purchase_events.count())

    abandoned_carts = (
        cart_events
        .join(
            purchase_events,
            on=[
                config.COL_USER_ID,
                config.COL_SESSION_ID,
                config.COL_PRODUCT_ID,
            ],
            how="left"
        )
        .filter(col("purchased_flag").isNull())
        .drop("purchased_flag")
    )

    print("\n=== ABANDONED CART EVENTS COUNT ===")
    print(abandoned_carts.count())

    print("\n=== ABANDONED CART SAMPLE ===")
    abandoned_carts.select(
        config.COL_USER_ID,
        config.COL_SESSION_ID,
        config.COL_PRODUCT_ID,
        config.COL_PRICE,
        "category",
        config.COL_TIMESTAMP,
    ).show(20, truncate=False)

    print("\n=== READING USER PROFILES DIRECTLY FROM MONGODB WITH SPARK CONNECTOR ===")

    user_profiles_raw = (
        spark.read
        .format("mongodb")
        .option("database", config.MONGO_DB_NAME)
        .option("collection", config.MONGO_USER_PROFILE_COLLECTION)
        .load()
    )

    print("\n=== RAW USER PROFILE SCHEMA FROM MONGODB ===")
    user_profiles_raw.printSchema()

    print("\n=== RAW USER PROFILE SAMPLE ===")
    user_profiles_raw.show(5, truncate=False)

    # Keep only top 2 categories for campaign matching.
    # Reason:
    # The dataset has only 5 real categories.
    # If we use top 5, almost every user has all categories, so every row becomes High_Discount.
    user_profiles = (
        user_profiles_raw
        .select(
            col("user_id"),
            expr("""
                transform(
                    filter(top_categories, x -> x.rank <= 2),
                    x -> x.category
                )
            """).alias("top_category_names")
        )
    )

    print("\n=== USER PROFILES PREPARED FOR SPARK JOIN: TOP 2 CATEGORIES ONLY ===")
    user_profiles.show(20, truncate=False)

    enriched = abandoned_carts.join(
        user_profiles,
        on=config.COL_USER_ID,
        how="left"
    )

    campaign = enriched.withColumn(
        "campaign_action",
        when(
            expr("array_contains(top_category_names, category)"),
            "High_Discount"
        ).otherwise("Standard_Reminder")
    )

    print("\n=== CAMPAIGN ACTION COUNTS ===")
    campaign.groupBy("campaign_action").count().show(truncate=False)

    print("\n=== CAMPAIGN SAMPLE ===")
    campaign.select(
        config.COL_USER_ID,
        config.COL_SESSION_ID,
        config.COL_PRODUCT_ID,
        config.COL_PRICE,
        "category",
        "top_category_names",
        "campaign_action",
    ).show(50, truncate=False)

    campaign_output = campaign.select(
        config.COL_USER_ID,
        config.COL_SESSION_ID,
        config.COL_PRODUCT_ID,
        config.COL_PRICE,
        "category",
        config.COL_TIMESTAMP,
        "top_category_names",
        "campaign_action",
    )

    print("\n=== WRITING CAMPAIGN OUTPUT ===")
    (
        campaign_output
        .write
        .mode("overwrite")
        .parquet(str(config.CAMPAIGN_DIR))
    )

    print(f"Campaign output saved to: {config.CAMPAIGN_DIR}")

    spark.stop()

    print("\nPhase 3 direct MongoDB-to-Spark cart abandonment campaign complete.")


if __name__ == "__main__":
    main()