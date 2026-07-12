"""
ETL Pipeline — Stage 2
Reads both Bronze sources (RAW.IOT_READINGS, RAW.OPENAQ_RAW) from Snowflake,
cleans/validates/enriches them with pandas, combines them, and reloads
CLEAN.AQI_CLEAN (Silver). Then re-runs the Gold aggregation so
ANALYTICS.CITY_DAILY is up to date.

This does a full refresh each run (simple + safe to re-run during a demo)
rather than an incremental load — fine for a hackathon-scale dataset.

Usage:
    python etl_pipeline.py
"""

import os
import sys
from datetime import datetime, timezone

import pandas as pd
from dotenv import load_dotenv

load_dotenv()

SNOWFLAKE_CONFIG = {
    "user": os.getenv("SNOWFLAKE_USER"),
    "password": os.getenv("SNOWFLAKE_PASSWORD"),
    "account": os.getenv("SNOWFLAKE_ACCOUNT"),
    "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
    "database": os.getenv("SNOWFLAKE_DATABASE", "SMART_CITY_AQI"),
    "schema": os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
}

# =====================================================================
# EPA AQI BREAKPOINTS — same table used by the simulator, kept here too
# so OpenAQ pm25 readings (which arrive without a precomputed AQI) get
# a consistent aqi_value / aqi_category.
# =====================================================================
AQI_BREAKPOINTS = [
    (0.0, 12.0, 0, 50, "Good"),
    (12.0, 35.4, 51, 100, "Moderate"),
    (35.4, 55.4, 101, 150, "Unhealthy for Sensitive"),
    (55.4, 150.4, 151, 200, "Unhealthy"),
    (150.4, 250.4, 201, 300, "Very Unhealthy"),
    (250.4, 500.4, 301, 500, "Hazardous"),
]

RISK_BY_CATEGORY = {
    "Good": "LOW",
    "Moderate": "LOW",
    "Unhealthy for Sensitive": "MEDIUM",
    "Unhealthy": "HIGH",
    "Very Unhealthy": "HIGH",
    "Hazardous": "CRITICAL",
}


def calculate_aqi(pm25):
    if pd.isna(pm25):
        return None, None
    pm25 = min(pm25, 500.4)
    for c_lo, c_hi, i_lo, i_hi, category in AQI_BREAKPOINTS:
        if c_lo <= pm25 <= c_hi:
            aqi = ((i_hi - i_lo) / (c_hi - c_lo)) * (pm25 - c_lo) + i_lo
            return round(aqi), category
    return 500, "Hazardous"


def get_connection():
    required = ["user", "password", "account", "warehouse"]
    if any(not SNOWFLAKE_CONFIG[key] for key in required):
        print("❌ Snowflake credentials missing from .env — the ETL step needs "
              "a live connection since it reads Bronze and writes Silver/Gold.")
        sys.exit(1)
    import snowflake.connector
    conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)

    # Explicitly select the warehouse — some sessions don't pick it up from
    # the connect() config alone, which throws "No active warehouse selected"
    # later on an unrelated query. Fail here instead, with a clear message.
    warehouse = SNOWFLAKE_CONFIG["warehouse"]
    try:
        cur = conn.cursor()
        cur.execute(f"USE WAREHOUSE {warehouse}")
        cur.close()
    except Exception as e:
        print(f"❌ Could not select warehouse '{warehouse}': {e}")
        print("   Check SNOWFLAKE_WAREHOUSE in your .env matches an existing, "
              "accessible warehouse name exactly (see Admin > Warehouses in Snowflake).")
        sys.exit(1)

    return conn


def read_table(conn, query):
    cur = conn.cursor()
    try:
        cur.execute(query)
        return cur.fetch_pandas_all()
    finally:
        cur.close()


# =====================================================================
# TRANSFORM — IoT
# =====================================================================
def transform_iot(df):
    if df.empty:
        return df

    df = df.dropna(subset=["PM25", "AQI_VALUE"])
    df = df[df["PM25"].between(0, 500)]
    df = df[df["CO2_PPM"].between(400, 2000)]
    df = df[df["HUMIDITY_PCT"].between(0, 100)]

    df["aqi_category"], df["health_risk"] = zip(*df["PM25"].map(
        lambda pm25: (lambda a, c: (c, RISK_BY_CATEGORY.get(c)))(*calculate_aqi(pm25))
    ))

    df = df.drop_duplicates(subset=["SENSOR_ID", "RECORDED_AT"])

    out = pd.DataFrame({
        "source": "iot_simulator",
        "city": df["CITY"],
        "sensor_id": df["SENSOR_ID"],
        "pm25": df["PM25"],
        "pm10": df["PM10"],
        "co2_ppm": df["CO2_PPM"],
        "aqi_value": df["AQI_VALUE"],
        "aqi_category": df["aqi_category"],
        "health_risk": df["health_risk"],
        "latitude": None,
        "longitude": None,
        "recorded_at": pd.to_datetime(df["RECORDED_AT"], utc=True).dt.tz_localize(None),
    })
    return out


# =====================================================================
# TRANSFORM — OpenAQ
# =====================================================================
def transform_openaq(df):
    if df.empty:
        return df

    df = df[df["POLLUTANT_TYPE"].isin(["pm25", "pm10"])]
    df = df[df["POLLUTANT_VALUE"] > 0]
    df["recorded_at"] = pd.to_datetime(df["RECORDED_AT"], utc=True).dt.tz_localize(None)

    is_pm25 = df["POLLUTANT_TYPE"] == "pm25"
    aqi_vals, categories, risks = [], [], []
    for pollutant, value in zip(df["POLLUTANT_TYPE"], df["POLLUTANT_VALUE"]):
        if pollutant == "pm25":
            aqi, cat = calculate_aqi(value)
        else:
            aqi, cat = None, None
        aqi_vals.append(aqi)
        categories.append(cat)
        risks.append(RISK_BY_CATEGORY.get(cat))

    out = pd.DataFrame({
        "source": "openaq_v3",
        "city": df["CITY"],
        "sensor_id": None,
        "pm25": df["POLLUTANT_VALUE"].where(is_pm25),
        "pm10": df["POLLUTANT_VALUE"].where(~is_pm25),
        "co2_ppm": None,
        "aqi_value": aqi_vals,
        "aqi_category": categories,
        "health_risk": risks,
        "latitude": df["LATITUDE"],
        "longitude": df["LONGITUDE"],
        "recorded_at": df["recorded_at"],
    })
    return out


# =====================================================================
# LOAD — Silver
# =====================================================================
INSERT_SILVER_SQL = """
    INSERT INTO CLEAN.AQI_CLEAN
        (source, city, sensor_id, pm25, pm10, co2_ppm, aqi_value,
         aqi_category, health_risk, latitude, longitude, recorded_at)
    VALUES
        (%(source)s, %(city)s, %(sensor_id)s, %(pm25)s, %(pm10)s, %(co2_ppm)s,
         %(aqi_value)s, %(aqi_category)s, %(health_risk)s, %(latitude)s,
         %(longitude)s, %(recorded_at)s)
"""


def load_silver(conn, combined_df):
    cur = conn.cursor()
    try:
        cur.execute("TRUNCATE TABLE CLEAN.AQI_CLEAN")
        records = combined_df.astype(object).where(pd.notna(combined_df), None).to_dict("records")

        # The Snowflake connector can't bind pandas.Timestamp / numpy.datetime64
        # objects directly (raises "Binding data in type (timestamp) is not
        # supported") — convert any Timestamp-like values to native Python
        # datetime objects first.
        for r in records:
            for key, value in r.items():
                if isinstance(value, pd.Timestamp):
                    r[key] = value.to_pydatetime()

        if records:
            cur.executemany(INSERT_SILVER_SQL, records)
        conn.commit()
    finally:
        cur.close()


def refresh_gold(conn):
    """Re-runs the Gold aggregation for today's date (see snowflake_schema.sql)."""
    cur = conn.cursor()
    try:
        cur.execute("DELETE FROM ANALYTICS.CITY_DAILY WHERE report_date = CURRENT_DATE()")
        cur.execute("""
            INSERT INTO ANALYTICS.CITY_DAILY
                (city, report_date, avg_aqi, max_aqi, min_aqi, avg_pm25, avg_co2, dominant_risk, reading_count)
            WITH daily_stats AS (
                SELECT
                    city, CURRENT_DATE() AS report_date,
                    AVG(aqi_value) AS avg_aqi, MAX(aqi_value) AS max_aqi, MIN(aqi_value) AS min_aqi,
                    AVG(pm25) AS avg_pm25, AVG(co2_ppm) AS avg_co2, COUNT(*) AS reading_count
                FROM CLEAN.AQI_CLEAN
                WHERE DATE(recorded_at) = CURRENT_DATE()
                GROUP BY city
            ),
            risk_counts AS (
                SELECT city, health_risk, COUNT(*) AS risk_count,
                       ROW_NUMBER() OVER (PARTITION BY city ORDER BY COUNT(*) DESC) AS rn
                FROM CLEAN.AQI_CLEAN
                WHERE DATE(recorded_at) = CURRENT_DATE() AND health_risk IS NOT NULL
                GROUP BY city, health_risk
            )
            SELECT d.city, d.report_date, d.avg_aqi, d.max_aqi, d.min_aqi,
                   d.avg_pm25, d.avg_co2, r.health_risk, d.reading_count
            FROM daily_stats d
            LEFT JOIN risk_counts r ON d.city = r.city AND r.rn = 1
        """)
        conn.commit()
    finally:
        cur.close()


def main():
    print(f"[{datetime.now(timezone.utc).isoformat()}] Starting ETL run...")
    conn = get_connection()

    try:
        print("Reading Bronze — RAW.IOT_READINGS ...")
        iot_raw = read_table(conn, "SELECT * FROM RAW.IOT_READINGS")
        print(f"  {len(iot_raw)} rows")

        print("Reading Bronze — RAW.OPENAQ_RAW ...")
        openaq_raw = read_table(conn, "SELECT * FROM RAW.OPENAQ_RAW")
        print(f"  {len(openaq_raw)} rows")

        print("Transforming IoT data...")
        iot_clean = transform_iot(iot_raw)
        print(f"  {len(iot_clean)} rows after cleaning")

        print("Transforming OpenAQ data...")
        openaq_clean = transform_openaq(openaq_raw)
        print(f"  {len(openaq_clean)} rows after cleaning")

        combined = pd.concat([iot_clean, openaq_clean], ignore_index=True)
        combined["processed_at"] = datetime.now(timezone.utc)
        print(f"Combined Silver dataset: {len(combined)} rows")

        print("Loading Silver — CLEAN.AQI_CLEAN ...")
        load_silver(conn, combined)

        print("Refreshing Gold — ANALYTICS.CITY_DAILY ...")
        refresh_gold(conn)

        print("✅ ETL run complete.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
