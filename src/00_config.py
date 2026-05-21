import os
from pathlib import Path
from pyspark.sql import SparkSession


# =========================
# WINDOWS SPARK FIX
# =========================
# Needed because Spark/Hadoop on Windows looks for winutils.exe and hadoop.dll.
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"
os.environ["PATH"] = r"C:\hadoop\bin;" + os.environ["PATH"]

if hasattr(os, "add_dll_directory"):
    os.add_dll_directory(r"C:\hadoop\bin")


# =========================
# PROJECT PATHS
# =========================
BASE_DIR = Path(r"C:\Users\kirol\Desktop\All\Projects\big data#2")

DATASET_DIR = BASE_DIR / "dataset"

OUTPUT_DIR = BASE_DIR / "output"
CLEANED_DIR = OUTPUT_DIR / "cleaned"
MARKET_BASKET_DIR = OUTPUT_DIR / "market_basket"
USER_AFFINITY_DIR = OUTPUT_DIR / "user_affinity"
CAMPAIGN_DIR = OUTPUT_DIR / "campaign"

DOCS_DIR = BASE_DIR / "docs"
SCREENSHOTS_DIR = BASE_DIR / "screenshots"


# =========================
# DATASET COLUMNS
# =========================
COL_TIMESTAMP = "timestamp"
COL_SESSION_ID = "session_id"
COL_USER_ID = "user_id"
COL_EVENT_TYPE = "event_type"
COL_PRODUCT_ID = "product_id"
COL_PRICE = "price"
COL_REFERRER = "referrer"
COL_USER_METADATA = "user_metadata"
COL_PRODUCT_METADATA = "product_metadata"


# =========================
# MONGODB SETTINGS
# =========================
MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB_NAME = "ecommerce_bigdata"
MONGO_USER_PROFILE_COLLECTION = "user_profiles"
MONGO_MARKET_BASKET_COLLECTION = "market_basket"


# =========================
# SPARK SESSION FUNCTION
# =========================
def get_spark(app_name: str = "Ecommerce Big Data Project") -> SparkSession:
    """
    Creates a SparkSession for this project.

    The project requires Apache Spark because the raw logs are large and
    should be processed using distributed/MapReduce-style operations.
    """

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.jars.packages", "org.mongodb.spark:mongo-spark-connector_2.13:11.0.1")
        .config("spark.mongodb.read.connection.uri", MONGO_URI)
        .config("spark.mongodb.write.connection.uri", MONGO_URI)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")
    return spark


# =========================
# HELPER FUNCTION
# =========================
def ensure_output_dirs() -> None:
    """
    Creates output folders if they do not already exist.
    """

    folders = [
        OUTPUT_DIR,
        CLEANED_DIR,
        MARKET_BASKET_DIR,
        USER_AFFINITY_DIR,
        CAMPAIGN_DIR,
        DOCS_DIR,
        SCREENSHOTS_DIR,
    ]

    for folder in folders:
        folder.mkdir(parents=True, exist_ok=True)