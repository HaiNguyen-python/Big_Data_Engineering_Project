import os
from minio import Minio

print("SCRIPT STARTING")

client = Minio(
    "127.0.0.1:9000",
    access_key="minioadmin",
    secret_key="minioadmin",
    secure=False
)

bucket_name = "taxi"
source_file = "data/yellow_tripdata_2024-01.parquet"
destination_file = "raw/data.parquet"

try:
    if not client.bucket_exists(bucket_name):
        client.make_bucket(bucket_name)
        print(f"SUCCESS: Created bucket '{bucket_name}'")
    else:
        print(f"INFO: Bucket '{bucket_name}' already exists")

    if os.path.exists(source_file):
        print(f"Uploading {source_file}...")
        client.fput_object(bucket_name, destination_file, source_file)
        print("INGESTION COMPLETE: Check MinIO now!")
    else:
        print(f"ERROR: File not found at {os.path.abspath(source_file)}")

except Exception as e:
    print(f"CRITICAL ERROR: {e}")