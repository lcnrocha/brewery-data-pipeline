import requests
import os
import math
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
import argparse


parser = argparse.ArgumentParser()
parser.add_argument(
    "--base_path",
    default=os.getenv("BASE_PATH", "./data")
)

args = parser.parse_args()

BASE_PATH = args.base_path
output_path = os.path.join(BASE_PATH, "bronze")


# Settings
BASE_URL = "https://api.openbrewerydb.org/v1/breweries"
PER_PAGE = 50  # Maximum recommended by the API


def get_total_metadata():

    #Consult the API metadata to determine the total number of records
    response = requests.get(f"{BASE_URL}/meta", timeout=15)
    response.raise_for_status()
    return int(response.json().get("total", 0))

def run_extract():

    spark = SparkSession.builder \
        .appName("Bees_Bronze_WSL") \
        .getOrCreate()
    
    try:
        # Retrieve metadata to avoid infinite loops
        total_records = get_total_metadata()
        total_pages = math.ceil(total_records / PER_PAGE)
        
        print(f"[INFO] Total de registros detectados: {total_records}")
        print(f"[INFO] Total de páginas a processar: {total_pages}")

        all_records = []

        # Pagination based on actual total (controlled range)
        for page in range(1, total_pages + 1):
            response = requests.get(
                BASE_URL,
                params={"page": page, "per_page": PER_PAGE},
                timeout=15
            )
            response.raise_for_status()
            data = response.json()
            
            if not data:
                break
                
            all_records.extend(data)
            print(f"[INFO] Progresso: {page}/{total_pages} páginas coletadas.")

        if not all_records:
            print("[WARNING] Nenhum dado extraído.")
            return

        # Schema
        bronze_schema = StructType([
            StructField("id", StringType(), True),
            StructField("name", StringType(), True),
            StructField("brewery_type", StringType(), True),
            StructField("address_1", StringType(), True),
            StructField("city", StringType(), True),
            StructField("state_province", StringType(), True),
            StructField("postal_code", StringType(), True),
            StructField("country", StringType(), True),
            StructField("longitude", StringType(), True), 
            StructField("latitude", StringType(), True), 
            StructField("phone", StringType(), True),
            StructField("website_url", StringType(), True),
            StructField("state", StringType(), True),
            StructField("street", StringType(), True)
        ])
        
        # Processing and saving
        df_bronze = spark.createDataFrame(all_records, schema=bronze_schema)
        
        # Adds processing timestamp as a data lineage best practice
        from pyspark.sql.functions import current_timestamp
        df_bronze = df_bronze.withColumn("ingested_at", current_timestamp())

        # Performance-optimized write
        df_bronze.coalesce(1).write.mode("overwrite").json(output_path)

        print(f"[SUCCESS] Extraction complete. Total: {df_bronze.count()} rows.")

    except Exception as e:
        print(f"[ERROR] Pipeline failure: {e}")
        raise

if __name__ == "__main__":
    run_extract()