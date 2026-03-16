from fastapi import FastAPI
import duckdb

app = FastAPI(title="NYC Taxi Analytics API", description="API for Big Data Engineering Project")

# Setup DuckDB to read from MinIO
con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET s3_endpoint='localhost:9000';")
con.execute("SET s3_access_key_id='minioadmin';")
con.execute("SET s3_secret_access_key='minioadmin';")
con.execute("SET s3_use_ssl=false; SET s3_url_style='path';")

@app.get("/")
def home():
    return {"status": "Online", "message": "NYC Taxi API is serving Gold Layer data"}

# Endpoint 1: Provider Summary 
@app.get("/vendor-summary")
def get_vendor_summary():
    query = "SELECT * FROM read_parquet('s3://taxi/gold/vendor_summary/*.parquet')"
    return con.execute(query).df().to_dict(orient="records")

# Endpoint 2: Hourly Demand 
@app.get("/hourly-demand")
def get_hourly_demand():
    try:
        query = "SELECT * FROM read_parquet('s3://taxi/gold/hourly_demand/*.parquet') ORDER BY pickup_hour"
        result = con.execute(query).df()
        
        if result.empty:
            return []
        return result.to_dict(orient="records")
    except Exception as e:
        print(f"API Error: {e}")
        return []

# Endpoint 3: High Revenue Vendors 
@app.get("/top-performers")
def get_top_performers():
    query = "SELECT * FROM read_parquet('s3://taxi/gold/vendor_summary/*.parquet') WHERE avg_fare > 15"
    return con.execute(query).df().to_dict(orient="records")