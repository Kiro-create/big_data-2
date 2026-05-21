import importlib

from pyspark.sql.functions import (
    col,
    collect_set,
    size,
    explode,
    count,
)

config = importlib.import_module("00_config")


def main():
    config.ensure_output_dirs()

    spark = config.get_spark("03 Phase 1 Market Basket Analysis")

    print("\n=== READING CLEANED DATASET ===")
    df = spark.read.parquet(str(config.CLEANED_DIR))

    print("\n=== TOTAL CLEANED ROWS ===")
    print(df.count())

    # Phase 1.1 uses only purchase events.
    purchases = df.filter(col(config.COL_EVENT_TYPE) == "purchase")

    print("\n=== PURCHASE ROWS ===")
    print(purchases.count())

    # Map/preparation step:
    # emit / keep (session_id, product_id) for purchase events.
    session_product_pairs = (
        purchases
        .select(config.COL_SESSION_ID, config.COL_PRODUCT_ID)
        .dropna()
        .dropDuplicates()
    )

    print("\n=== SESSION-PRODUCT PAIRS ===")
    print(session_product_pairs.count())

    # Grouping step:
    # group all purchased products by session_id to build each shopping basket.
    session_items = (
        session_product_pairs
        .groupBy(config.COL_SESSION_ID)
        .agg(collect_set(config.COL_PRODUCT_ID).alias("items"))
    )

    print("\n=== SESSIONS WITH PURCHASED ITEMS ===")
    print(session_items.count())

    # Only sessions with at least 2 different purchased products can make item pairs.
    baskets = session_items.filter(size(col("items")) >= 2)

    print("\n=== SESSIONS WITH 2+ PURCHASED ITEMS ===")
    print(baskets.count())

    print("\n=== SAMPLE BASKETS ===")
    baskets.show(10, truncate=False)

    # Generate item pairs inside each session.
    # This is the co-occurrence step:
    # for each purchased basket, generate every pair of products bought together.
    pairs = (
        baskets
        .select(
            config.COL_SESSION_ID,
            explode("items").alias("item_1"),
            col("items").alias("all_items")
        )
        .select(
            config.COL_SESSION_ID,
            col("item_1"),
            explode("all_items").alias("item_2")
        )
        .filter(col("item_1") < col("item_2"))
        .select("item_1", "item_2")
    )

    # Reduce step:
    # group by product pair and count how often it appears globally.
    pair_counts = (
        pairs
        .groupBy("item_1", "item_2")
        .agg(count("*").alias("co_purchase_count"))
        .orderBy(col("co_purchase_count").desc(), col("item_1"), col("item_2"))
    )

    print("\n=== TOP 50 CO-PURCHASED ITEM PAIRS ===")
    pair_counts.show(50, truncate=False)

    print("\n=== WRITING MARKET BASKET OUTPUT ===")
    (
        pair_counts
        .write
        .mode("overwrite")
        .parquet(str(config.MARKET_BASKET_DIR))
    )

    print(f"Market basket output saved to: {config.MARKET_BASKET_DIR}")

    spark.stop()


if __name__ == "__main__":
    main()