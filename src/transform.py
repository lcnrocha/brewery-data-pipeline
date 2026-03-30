from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
import os
import argparse

# Dynamic path
parser = argparse.ArgumentParser()
parser.add_argument(
    "--base_path",
    default=os.getenv("BASE_PATH", "./data")
)

args = parser.parse_args()
BASE_PATH = args.base_path
INPUT_PATH = os.path.join(BASE_PATH, "bronze")
OUTPUT_PATH = os.path.join(BASE_PATH, "silver")

def run_transform():
    
    spark = SparkSession.builder \
        .appName("BreweryPipelineSilver") \
        .getOrCreate()

    print(f"[INFO] Reading files recursively in: {INPUT_PATH}")

    # Data reading (Spark reads all JSONs in the folder at once)
    df = spark.read \
        .option("recursiveFileLookup", "true") \
        .json(INPUT_PATH)

    # Cleaning and transformation
    # Filters where country and state are not null
    df_cleaned = df.filter(df.country.isNotNull() & df.state.isNotNull())

    # Normalization (equivalent to your normalize_text using Spark Functions)
    # Remove accents and replace spaces with underscore
    # List of characters for basic conversion
    acentos = 'áàâãäéèêëíìîïóòôõöúùûüçÁÀÂÃÄÉÈÊËÍÌÎÏÓÒÔÕÖÚÙÛÜÇ'
    sem_acentos = 'aaaaaeeeeiiiiooooouuuucAAAAAEEEEIIIIOOOOOUUUUC'

    df_transformed = df_cleaned.withColumn(
        "country",
        F.translate(F.col("country"), acentos, sem_acentos)
    ).withColumn(
        "country", F.regexp_replace(F.lower(F.col("country")), " ", "_")
    ).withColumn(
        "state",
        F.translate(F.col("state"), acentos, sem_acentos)
    ).withColumn(
        "state", F.regexp_replace(F.lower(F.col("state")), " ", "_")
    )

    # Selection of final columns
    df_final = df_transformed.select(
        "id",
        "name",
        "brewery_type",
        "country",
        "state"
    )

    # Write in Parquet partitioned by location: country=X/state=Y/
    try:
        df_final.write.mode("overwrite") \
            .partitionBy("country", "state") \
            .parquet(OUTPUT_PATH)
        
        print(f"[INFO] Processing complete. Data saved to: {OUTPUT_PATH}")
    except Exception as e:
        print(f"[ERROR] Failed to save data: {e}")

if __name__ == "__main__":
    run_transform()