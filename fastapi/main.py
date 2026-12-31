from fastapi import FastAPI, Header, HTTPException
from clickhouse_driver import Client
import os

app = FastAPI(title="Air Quality API")

# Settings
API_KEY = os.getenv("API_KEY", "myapikey123")
CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "admin123")
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "airquality")
# Database connection
def get_client():
    return Client(
        host=CLICKHOUSE_HOST,
        user=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DB
    )

# API Key check
def verify_api_key(x_api_key: str):
    if x_api_key != API_KEY:
        raise HTTPException(
            status_code=401,
            detail="Invalid API Key"
        )

# Health check endpoint
@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "Air Quality API"
    }
# Get all features endpoint
@app.get("/features")
def get_features(
    x_api_key: str = Header(...)
):
    verify_api_key(x_api_key)
    client = get_client()
    rows = client.execute(
        "SELECT * FROM gold_features LIMIT 100"
    )
    return {"data": rows}

# Get features by station endpoint
@app.get("/features/{station_id}")
def get_features_by_station(
    station_id: str,
    x_api_key: str = Header(...)
):
    verify_api_key(x_api_key)
    client = get_client()
    rows = client.execute(
        "SELECT * FROM gold_features WHERE station_id = %(station_id)s",
        {"station_id": station_id}
    )
    return {"station_id": station_id, "data": rows}
# Get features by date range endpoint
@app.get("/features/date/{start_date}/{end_date}")
def get_features_by_date(
    start_date: str,
    end_date: str,
    x_api_key: str = Header(...)
):
    verify_api_key(x_api_key)
    client = get_client()
    rows = client.execute(
        """SELECT * FROM gold_features 
        WHERE date_local BETWEEN %(start)s AND %(end)s
        ORDER BY date_local""",
        {"start": start_date, "end": end_date}
    )
    return {
        "start_date": start_date,
        "end_date": end_date,
        "data": rows
    }

# Get summary statistics endpoint
@app.get("/summary")
def get_summary(
    x_api_key: str = Header(...)
):
    verify_api_key(x_api_key)
    client = get_client()
    rows = client.execute(
        """SELECT 
            parameter,
            COUNT(*) as total_records,
            AVG(aqi_value) as avg_aqi,
            MAX(aqi_value) as max_aqi,
            MIN(aqi_value) as min_aqi
        FROM gold_features
        GROUP BY parameter"""
    )
    return {"summary": rows}
