NYC Taxi Analytics Pipeline (DEAI) - 2026 

Final Project - Big Data Engineering

This project implements a complete Big Data Engineering Pipeline using the Medallion Architecture (Raw, Silver, Gold). It handles large-scale NYC Taxi trip data using Apache Spark for distributed ETL, MinIO for S3-compatible object storage, and FastAPI with DuckDB for high-performance data serving.

1. Architecture OverviewThe system follows a modern decoupled storage and compute architecture, ensuring scalability and efficiency.

+ Storage Layer: MinIO acts as the Data Lake/Object Store.
+ Compute Layer: Apache Spark (PySpark) performs cleaning and aggregations.
+ Serving Layer: FastAPI coupled with DuckDB allows SQL-on-Parquet querying directly from S3.
+ Visualization Layer: Jupyter Notebook with Seaborn/Matplotlib for business insights.
+ Data Flow Diagram 
    A[(NYC Data)] -->|Python Ingestion| B[(MinIO: Raw)]
    B -->|Spark ETL| C[Data Cleaning]
    C -->|Store| D[(MinIO: Silver)]
    D -->|Feature Eng| E[(MinIO: Gold)]
    E -->|DuckDB Query| F[FastAPI Server]
    F -->|REST API| G[Jupyter Analysis]

-------------------------------------------------------------------------------------------------------------------------------------------------

2. Project StructurePlaintextfinal-project-deai/
├── data/               # Source data files (.parquet)
├── docker/             # Infrastructure orchestration
│   └── docker-compose.yml
├── notebooks/          # Data visualization and reporting
│   └── analysis.ipynb  
├── src/                # Core source code
│   ├── api/            
│   │   └── main.py     # FastAPI & DuckDB implementation
│   ├── ingestion.py    # Local-to-S3 data loader
│   └── spark_etl.py    # Medallion Spark transformation logic
└── README.md           # Project documentation

-------------------------------------------------------------------------------------------------------------------------------------------------

3. Data Lake Implementation

The Data Lake is organized into three logical layers within the MinIO taxi bucket:
+ Raw: Parquet -  Original NYC TLC trip records.
+ Silver: Parquet - Cleaned data (no nulls, valid timestamps, positive fares).
+ Gold: Parquet - Business-ready metrics (Vendor stats, Hourly demand).

-------------------------------------------------------------------------------------------------------------------------------------------------

4. Pipeline Details

Data Processing (Spark)

The spark_etl.py script executes the following transformations:
+ Ingestion: Reads distributed Parquet files from s3a://taxi/raw/.
+ Cleaning: Filters out records with zero distance, invalid passenger counts, or negative fares.
+ Feature Engineering: Extracts pickup_hour and day_of_week for temporal analysis.
+ Aggregation: Generates summary tables for Vendor performance and Hourly demand trends.

API Layer (FastAPI & DuckDB)

Leveraging DuckDB's ability to read Parquet files directly from S3, the API provides:
+ GET /vendor-summary: Aggregated metrics (trips, avg fare) per Vendor.
+ GET /hourly-demand: Trip counts grouped by hour of the day.

-------------------------------------------------------------------------------------------------------------------------------------------------

5. Setup and Execution

Prerequisites
+ Docker & Docker Desktop
+ Python 3.10
+ MinIO Python Client (pip install minio)

Installation & Running
+ Start Infrastructure: 
    cd docker
    docker compose up -d

+ Ingest Data: 
    python src/ingestion.py

+ Run Spark ETL: 
    docker cp src/spark_etl.py final-spark:/opt/spark/spark_etl.py
    docker exec -it final-spark /opt/spark/bin/spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 /opt/spark/spark_etl.py

+ Launch API: 
    python -m uvicorn src.api.main:app --reload

-------------------------------------------------------------------------------------------------------------------------------------------------

6. Data Analysis Results & Interpretation

Based on the January 2024 dataset, our analysis produced the following insights:

+ Market Share: Vendor 2 (VeriFone) dominates the market significantly, handling approximately 2.08 million trips compared to 638,000 by Vendor 1 (CMT).

+ Pricing: Average fares remain highly consistent between vendors ($17.53 vs $18.72), indicating a stable, competitive pricing environment.

+ Temporal Trends: Taxi demand in NYC follows a clear circadian rhythm, reaching its absolute peak at 18:00 (6:00 PM), coinciding with the evening rush hour.