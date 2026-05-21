import importlib
import time
from pymongo import MongoClient

config = importlib.import_module("00_config")


def show_user_profile(db, user_id: str):
    collection = db[config.MONGO_USER_PROFILE_COLLECTION]

    print(f"\n=== USER PROFILE LOOKUP: {user_id} ===")

    start_time = time.perf_counter()
    profile = collection.find_one({"_id": user_id})
    elapsed_ms = (time.perf_counter() - start_time) * 1000

    if profile is None:
        print("No user profile found.")
        print(f"Lookup time: {elapsed_ms:.2f} ms")
        return

    print(f"\nUser ID: {profile.get('user_id', user_id)}")
    print("Top affinity categories:")

    top_categories = profile.get("top_categories", [])

    if not top_categories:
        print("No top categories found for this user.")
        print(f"Lookup time: {elapsed_ms:.2f} ms")
        return

    for category in top_categories:
        rank = category.get("rank")
        name = category.get("category")
        score = category.get("affinity_score")
        event_count = category.get("event_count")

        print(
            f"  {rank}. {name} "
            f"| score: {score} "
            f"| events: {event_count}"
        )

    print(f"Lookup time: {elapsed_ms:.2f} ms")


def show_item_recommendations(db, product_id: str):
    collection = db[config.MONGO_MARKET_BASKET_COLLECTION]

    print(f"\n=== ITEM RECOMMENDATIONS FOR: {product_id} ===")

    start_time = time.perf_counter()

    results = list(
        collection
        .find(
            {
                "$or": [
                    {"item_1": product_id},
                    {"item_2": product_id},
                ]
            }
        )
        .sort("co_purchase_count", -1)
        .limit(10)
    )

    elapsed_ms = (time.perf_counter() - start_time) * 1000

    if not results:
        print("No related item recommendations found for this product.")
        print(f"Lookup time: {elapsed_ms:.2f} ms")
        return

    for rank, row in enumerate(results, start=1):
        related_item = row["item_2"] if row["item_1"] == product_id else row["item_1"]
        count = row["co_purchase_count"]

        print(
            f"  {rank}. Recommend {related_item} "
            f"| bought together {count} time(s)"
        )

    print(f"Lookup time: {elapsed_ms:.2f} ms")


def show_top_user_examples(db, limit: int = 10):
    collection = db[config.MONGO_USER_PROFILE_COLLECTION]

    print(f"\n=== TOP {limit} USER PROFILE EXAMPLES ===")

    results = collection.find(
        {},
        {"_id": 1, "top_categories": 1}
    ).limit(limit)

    found = False

    for rank, user in enumerate(results, start=1):
        found = True
        user_id = user.get("_id")
        top_categories = user.get("top_categories", [])

        if top_categories:
            first_category = top_categories[0].get("category")
            first_score = top_categories[0].get("affinity_score")
            print(
                f"  {rank}. {user_id} "
                f"| top category: {first_category} "
                f"| score: {first_score}"
            )
        else:
            print(f"  {rank}. {user_id} | no category data")

    if not found:
        print("No user profile examples found.")


def show_top_market_basket_examples(db, limit: int = 10):
    collection = db[config.MONGO_MARKET_BASKET_COLLECTION]

    print(f"\n=== TOP {limit} MARKET BASKET EXAMPLES ===")

    results = collection.find(
        {},
        {"_id": 0, "item_1": 1, "item_2": 1, "co_purchase_count": 1}
    ).sort("co_purchase_count", -1).limit(limit)

    found = False

    for rank, row in enumerate(results, start=1):
        found = True
        print(
            f"  {rank}. {row['item_1']} + {row['item_2']} "
            f"| bought together {row['co_purchase_count']} time(s)"
        )

    if not found:
        print("No market basket examples found.")


def show_collection_summary(db):
    print("\n=== MONGODB COLLECTION SUMMARY ===")

    user_count = db[config.MONGO_USER_PROFILE_COLLECTION].count_documents({})
    basket_count = db[config.MONGO_MARKET_BASKET_COLLECTION].count_documents({})

    print(f"User profiles stored: {user_count}")
    print(f"Market basket pairs stored: {basket_count}")

    sample_user = db[config.MONGO_USER_PROFILE_COLLECTION].find_one()
    sample_pair = db[config.MONGO_MARKET_BASKET_COLLECTION].find_one()

    if sample_user is not None:
        print(f"\nExample user_id you can try: {sample_user.get('_id')}")

    if sample_pair is not None:
        print(
            "Example item_id you can try: "
            f"{sample_pair.get('item_1')} or {sample_pair.get('item_2')}"
        )


def main():
    print("\n=== CONNECTING TO MONGODB ===")

    client = MongoClient(config.MONGO_URI)
    client.admin.command("ping")
    print("MongoDB connection OK")

    db = client[config.MONGO_DB_NAME]

    show_top_user_examples(db)
    show_top_market_basket_examples(db)

    show_collection_summary(db)

    print("\n=== ENTER DEMO INPUTS ===")

    user_id = input("Enter user_id to look up: ").strip()
    product_id = input("Enter product_id / item_id to look up: ").strip()

    if user_id:
        show_user_profile(db, user_id)
    else:
        print("\nNo user_id entered. Skipping user profile lookup.")

    if product_id:
        show_item_recommendations(db, product_id)
    else:
        print("\nNo product_id entered. Skipping market basket lookup.")

    client.close()

    print("\nPhase 2 MongoDB query demo complete.")


if __name__ == "__main__":
    main()