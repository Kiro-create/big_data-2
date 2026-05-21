import importlib

from pymongo import MongoClient
from pyspark.sql.functions import col, concat, lit

config = importlib.import_module("00_config")


BATCH_SIZE = 1000

# Controls how many Spark partitions write to MongoDB.
WRITE_PARTITIONS = 4


def write_user_profiles_to_mongo(spark, db):
    print("\n=== READING USER AFFINITY OUTPUT ===")
    user_profiles_df = spark.read.parquet(str(config.USER_AFFINITY_DIR))

    print("\n=== USER PROFILE COUNT ===")
    user_profile_count = user_profiles_df.count()
    print(user_profile_count)

    collection = db[config.MONGO_USER_PROFILE_COLLECTION]

    # Clean old data so reruns do not duplicate results.
    collection.delete_many({})

    print("\n=== INSERTING USER PROFILES INTO MONGODB USING SPARK PARTITIONS ===")

    mongo_user_profiles_df = user_profiles_df.select(
        col(config.COL_USER_ID).alias("_id"),
        col(config.COL_USER_ID).alias("user_id"),
        col("top_categories")
    )

    (
        mongo_user_profiles_df
        .repartition(WRITE_PARTITIONS)
        .write
        .format("mongodb")
        .mode("append")
        .option("database", config.MONGO_DB_NAME)
        .option("collection", config.MONGO_USER_PROFILE_COLLECTION)
        .save()
    )

    collection.create_index("user_id")

    actual_count = collection.count_documents({})
    print(f"Finished user profiles inserted: {actual_count}")


def write_market_basket_to_mongo(spark, db):
    print("\n=== READING MARKET BASKET OUTPUT ===")
    market_basket_df = spark.read.parquet(str(config.MARKET_BASKET_DIR))

    print("\n=== MARKET BASKET PAIR COUNT ===")
    market_basket_count = market_basket_df.count()
    print(market_basket_count)

    collection = db[config.MONGO_MARKET_BASKET_COLLECTION]

    # Clean old data so reruns do not duplicate results.
    collection.delete_many({})

    print("\n=== INSERTING TOP MARKET BASKET PAIRS INTO MONGODB USING SPARK PARTITIONS ===")

    # Store top pairs only to keep MongoDB small and useful for demo.
    top_pairs = (
        market_basket_df
        .orderBy("co_purchase_count", ascending=False)
        .limit(10000)
    )

    mongo_market_basket_df = top_pairs.select(
        concat(col("item_1"), lit("__"), col("item_2")).alias("_id"),
        col("item_1"),
        col("item_2"),
        col("co_purchase_count")
    )

    (
        mongo_market_basket_df
        .repartition(WRITE_PARTITIONS)
        .write
        .format("mongodb")
        .mode("append")
        .option("database", config.MONGO_DB_NAME)
        .option("collection", config.MONGO_MARKET_BASKET_COLLECTION)
        .save()
    )

    collection.create_index("item_1")
    collection.create_index("item_2")
    collection.create_index("co_purchase_count")

    actual_count = collection.count_documents({})
    print(f"Finished market basket pairs inserted: {actual_count}")


def main():
    config.ensure_output_dirs()

    spark = config.get_spark("05 Phase 2 MongoDB Ingestion")

    print("\n=== CONNECTING TO MONGODB ===")
    client = MongoClient(config.MONGO_URI)

    # Test connection
    client.admin.command("ping")
    print("MongoDB connection OK")

    db = client[config.MONGO_DB_NAME]

    write_user_profiles_to_mongo(spark, db)
    write_market_basket_to_mongo(spark, db)

    print("\n=== MONGODB COLLECTION COUNTS ===")
    print(f"user_profiles: {db[config.MONGO_USER_PROFILE_COLLECTION].count_documents({})}")
    print(f"market_basket: {db[config.MONGO_MARKET_BASKET_COLLECTION].count_documents({})}")

    client.close()
    spark.stop()

    print("\nPhase 2 MongoDB ingestion complete.")


if __name__ == "__main__":
    main()