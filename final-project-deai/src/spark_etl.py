from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def create_spark_session():
    spark = SparkSession.builder \
        .appName("NYC Taxi ETL Pipeline") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://final-minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .getOrCreate()
    return spark

def process_taxi_data():
    spark = create_spark_session()
    
    try:
        # 1. READ (Raw Layer) 
        raw_path = "s3a://taxi/raw/*.parquet" 
        df_raw = spark.read.parquet(raw_path)
        print(f"--- SUCCESS: Ingested {df_raw.count()} raw records ---")

        # 2. DATA CLEANING
        df_cleaned = df_raw.filter(
            (F.col("trip_distance") > 0) & 
            (F.col("passenger_count") > 0) & 
            (F.col("fare_amount") > 0)
        ).dropna(subset=["VendorID", "tpep_pickup_datetime"])
        
        # 3. FEATURE ENGINEERING
        df_silver = df_cleaned.withColumn("pickup_hour", F.hour("tpep_pickup_datetime")) \
                              .withColumn("day_of_week", F.dayofweek("tpep_pickup_datetime"))

        df_silver.write.mode("overwrite").parquet("s3a://taxi/silver/trip_data_enriched")
        print("--- SILVER LAYER SAVED ---")

        # 4. AGGREGATIONS (Gold Layer)
        df_vendor_gold = df_silver.groupBy("VendorID").agg(
            F.count("*").alias("total_trips"),
            F.avg("fare_amount").alias("avg_fare")
        )

        df_hourly_gold = df_silver.groupBy("pickup_hour").agg(
            F.count("*").alias("trip_count")
        ).orderBy("pickup_hour")

        # 5. WRITE GOLD
        df_vendor_gold.write.mode("overwrite").parquet("s3a://taxi/gold/vendor_summary")
        df_hourly_gold.write.mode("overwrite").parquet("s3a://taxi/gold/hourly_demand")
        
        print("--- GOLD LAYER SAVED: PIPELINE COMPLETE ---")

    except Exception as e:
        print(f"--- ERROR DURING ETL: {e} ---")
    finally:
        spark.stop()

if __name__ == "__main__":
    process_taxi_data()