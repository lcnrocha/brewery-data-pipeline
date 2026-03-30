from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from datetime import datetime
import os
import argparse

# Dinamic path
parser = argparse.ArgumentParser()
parser.add_argument(
    "--base_path",
    default=os.getenv("BASE_PATH", "./data")
)

args = parser.parse_args()

BASE_PATH = args.base_path
INPUT_PATH = os.path.join(BASE_PATH, "silver")
OUTPUT_PATH = os.path.join(BASE_PATH, "gold")


def run_aggregate():
    
    spark = SparkSession.builder \
        .appName("BreweryPipelineGold") \
        .getOrCreate()

    print(f"[INFO] Reading data from the Silver layer in: {INPUT_PATH}")

    try:
        # Reading Parquet data
        # Spark automatically reads partitioned folders (country/state) as columns
        df_silver = spark.read.parquet(INPUT_PATH)

        if df_silver.count() == 0:
            print("[WARNING] No data found in the Silver layer.")
            return

        # Aggregation (Groups by country, state and type, counting IDs)
        # Spark already handles casting and data types in an optimized way
        df_gold = df_silver.groupBy("country", "state", "brewery_type") \
            .agg(F.count("id").alias("total_breweries"))

        # Generate file name with timestamp (Spark standard)
        execution_date = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        final_output_path = os.path.join(OUTPUT_PATH, f"aggregated_{execution_date}")

        # Writing data in Parquet format
        # Note: Spark will save it as a folder containing internal parquet files
        df_gold.write.mode("overwrite").parquet(final_output_path)

        print(f"[SUCCESS] Gold layer successfully generated in: {final_output_path}")
        df_gold.show(10) # Show top 10

    except Exception as e:
        print(f"[ERROR] Aggregation failed for Gold layer: {e}")
    finally:
        # Optional: spark.stop() if this is the only job in the script
        pass

if __name__ == "__main__":
    run_aggregate()