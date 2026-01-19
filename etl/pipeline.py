"""Simplified weather ETL pipeline"""
import requests
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
import os

# Configuration
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "postgres"),
    "port": int(os.getenv("DB_PORT", 5432)),
    "database": os.getenv("DB_NAME", "weather_db"),
    "user": os.getenv("DB_USER", "airflow"),
    "password": os.getenv("DB_PASSWORD", "airflow"),
}

CITIES = [
    {"city": "Trivandrum", "lat": 8.5241, "lon": 76.9366},
    {"city": "Kochi", "lat": 9.9312, "lon": 76.2673},
    {"city": "Calicut", "lat": 11.2588, "lon": 75.7804},
]

API_URL = "https://api.open-meteo.com/v1/forecast"


def extract(lat: float, lon: float) -> pd.DataFrame:
    """Extract weather data from Open-Meteo API"""
    response = requests.get(
        API_URL,
        params={
            "latitude": lat,
            "longitude": lon,
            "daily": ["temperature_2m_max", "temperature_2m_min", "precipitation_sum"],
            "timezone": "Asia/Kolkata",
        },
        timeout=30,
    )
    response.raise_for_status()
    data = response.json()["daily"]
    return pd.DataFrame(data)


def transform(df: pd.DataFrame, city: str, lat: float, lon: float) -> pd.DataFrame:
    """Transform and enrich weather data"""
    df["date"] = pd.to_datetime(df["time"]).dt.date
    df = df[["date", "temperature_2m_max", "temperature_2m_min", "precipitation_sum"]].dropna()
    df["city"] = city
    df["latitude"] = lat
    df["longitude"] = lon
    return df[["city", "latitude", "longitude", "date", "temperature_2m_max", "temperature_2m_min", "precipitation_sum"]]


def load(df: pd.DataFrame) -> None:
    """Load data to PostgreSQL"""
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()
    
    query = """
    INSERT INTO weather_data (city, latitude, longitude, date, temperature_2m_max, temperature_2m_min, precipitation_sum)
    VALUES %s ON CONFLICT(city, date) DO UPDATE SET
        temperature_2m_max = EXCLUDED.temperature_2m_max,
        temperature_2m_min = EXCLUDED.temperature_2m_min,
        precipitation_sum = EXCLUDED.precipitation_sum
    """
    
    execute_values(cur, query, df.to_records(index=False).tolist())
    conn.commit()
    cur.close()
    conn.close()


def run_etl() -> None:
    """Execute ETL pipeline for all cities"""
    for city_info in CITIES:
        print(f"Processing {city_info['city']}...")
        raw_df = extract(city_info["lat"], city_info["lon"])
        transformed_df = transform(raw_df, city_info["city"], city_info["lat"], city_info["lon"])
        load(transformed_df)
        print(f"✓ {city_info['city']} completed")
    print("✓ ETL pipeline finished successfully!")
