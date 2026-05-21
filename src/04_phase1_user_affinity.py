import importlib

from pyspark.sql.functions import (
    col,
    when,
    sum as spark_sum,
    count as spark_count,
    collect_list,
    struct,
    row_number,
    sort_array,
)

from pyspark.sql.window import Window

config = importlib.import_module("00_config")

def main():
    config.ensure_output_dirs()

    spark = config.get_spark("04 Phase 1 User Affinity Aggregation")

    print("\n=== READING CLEANED DATASET ===")
    df = spark.read.parquet(str(config.CLEANED_DIR))

    print("\n=== TOTAL CLEANED ROWS ===")
    print(df.count())

    # For user affinity, we need user_id, event_type, and category.
    # Unknown/NULL categories are not useful for recommendation logic,
    # so we keep only real product categories.
    affinity_input = df.filter(
        col(config.COL_USER_ID).isNotNull()
        & col(config.COL_EVENT_TYPE).isin("view", "cart", "purchase")
        & col("category").isNotNull()
        & (~col("category").isin("Unknown", "NULL"))
    )

    print("\n=== ROWS WITH KNOWN CATEGORY ===")
    print(affinity_input.count())

    print("\n=== KNOWN CATEGORY COUNTS ===")
    affinity_input.groupBy("category").count().orderBy("count", ascending=False).show(50, truncate=False)

    # Assign weights:
    # view = 1, cart = 3, purchase = 5
    weighted = affinity_input.withColumn(
        "event_weight",
        when(col(config.COL_EVENT_TYPE) == "view", 1)
        .when(col(config.COL_EVENT_TYPE) == "cart", 3)
        .when(col(config.COL_EVENT_TYPE) == "purchase", 5)
        .otherwise(0)
    )

    # MapReduce idea:
    # Map step: emit (user_id, category) -> event_weight
    # Reduce step: sum weights by user/category
    user_category_scores = (
        weighted
        .groupBy(config.COL_USER_ID, "category")
        .agg(
            spark_sum("event_weight").alias("affinity_score"),
            spark_count("*").alias("event_count")
        )
    )

    print("\n=== USER-CATEGORY SCORE SAMPLE ===")
    user_category_scores.orderBy(col("affinity_score").desc()).show(30, truncate=False)

    # Rank categories per user.
    window_spec = Window.partitionBy(config.COL_USER_ID).orderBy(
        col("affinity_score").desc(),
        col("event_count").desc(),
        col("category")
    )

    ranked = user_category_scores.withColumn(
        "rank",
        row_number().over(window_spec)
    )

    top_categories = ranked.filter(col("rank") <= 5)

    print("\n=== TOP CATEGORIES SAMPLE ===")
    top_categories.orderBy(config.COL_USER_ID, "rank").show(50, truncate=False)

    # Make one document-like row per user for MongoDB later.
    user_profiles = (
        top_categories
        .groupBy(config.COL_USER_ID)
        .agg(
            sort_array(
                collect_list(
                    struct(
                        col("rank"),
                        col("category"),
                        col("affinity_score"),
                        col("event_count")
                    )
                )
            ).alias("top_categories")
        )
    )

    print("\n=== USER PROFILE SAMPLE ===")
    user_profiles.show(20, truncate=False)

    print("\n=== NUMBER OF USER PROFILES ===")
    print(user_profiles.count())

    print("\n=== WRITING USER AFFINITY OUTPUT ===")
    (
        user_profiles
        .write
        .mode("overwrite")
        .parquet(str(config.USER_AFFINITY_DIR))
    )

    print(f"User affinity output saved to: {config.USER_AFFINITY_DIR}")

    spark.stop()


if __name__ == "__main__":
    main()