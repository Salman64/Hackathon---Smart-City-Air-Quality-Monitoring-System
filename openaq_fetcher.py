import requests
import csv
import time
import sys
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
import os

# =====================================================
# CONFIGURATION & AUTHENTICATION
# =====================================================
load_dotenv()

BASE_URL = os.getenv("OPENAQ_BASE_URL", "https://api.openaq.org/v3")
API_KEY = os.getenv("OPENAQ_API_KEY")  # never hardcode — comes from your .env only

if not API_KEY:
    print("❌ ERROR: OPENAQ_API_KEY environment variable not found in your .env file!")
    print("Please create a .env file in this directory containing: OPENAQ_API_KEY=your_key")
    sys.exit(1)

headers = {
    "X-API-Key": API_KEY
}

CSV_FILE = "openaq_pakistan_data.csv"

# =====================================================
# SNOWFLAKE CONNECTION (optional — falls back to CSV-only if not configured)
# =====================================================
SNOWFLAKE_CONFIG = {
    "user": os.getenv("SNOWFLAKE_USER"),
    "password": os.getenv("SNOWFLAKE_PASSWORD"),
    "account": os.getenv("SNOWFLAKE_ACCOUNT"),
    "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
    "database": os.getenv("SNOWFLAKE_DATABASE", "SMART_CITY_AQI"),
    "schema": os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
}

OPENAQ_INSERT_SQL = """
    INSERT INTO RAW.OPENAQ_RAW
        (location_id, station_name, city, country_code, latitude, longitude,
         pollutant_type, pollutant_value, unit, recorded_at)
    VALUES
        (%(location_id)s, %(station_name)s, %(city)s, %(country_code)s,
         %(latitude)s, %(longitude)s, %(pollutant_type)s, %(pollutant_value)s,
         %(unit)s, %(recorded_at)s)
"""


def get_snowflake_connection():
    required = ["user", "password", "account", "warehouse"]
    if any(not SNOWFLAKE_CONFIG[key] for key in required):
        print("⚠️  Snowflake credentials not set in .env — running in CSV-only mode.")
        return None
    try:
        import snowflake.connector
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        print("✅ Connected to Snowflake — inserting into RAW.OPENAQ_RAW as we go.")
        return conn
    except Exception as e:
        print(f"⚠️  Could not connect to Snowflake ({e}) — running in CSV-only mode.")
        return None


def insert_row_to_snowflake(conn, row):
    if conn is None or not row.get("latest_value"):
        return
    try:
        cur = conn.cursor()
        cur.execute(OPENAQ_INSERT_SQL, {
            "location_id": row["location_id"],
            "station_name": row["station_name"],
            "city": row["city"],
            "country_code": row["country_code"],
            "latitude": row["latitude"] or None,
            "longitude": row["longitude"] or None,
            "pollutant_type": row["pollutant_type"],
            "pollutant_value": row["latest_value"],
            "unit": row["unit"],
            "recorded_at": row["latest_datetime"] or None,
        })
        conn.commit()
        cur.close()
    except Exception as e:
        print(f"⚠️  Snowflake insert failed for sensor {row.get('sensor_id')}: {e}")


sf_conn = get_snowflake_connection()

# =====================================================
# STEP 1: GET PAKISTAN LOCATIONS
# =====================================================
print("Fetching Pakistan Locations...")
location_url = f"{BASE_URL}/locations"
params = {
    "iso": "PK",   # FIX: "country_id" is not a valid v3 param and was silently
                   # ignored, so the old code was pulling ALL countries, not
                   # just Pakistan. "iso" (ISO 3166-1 alpha-2) is the correct,
                   # simplest filter — no need to look up a numeric country ID.
    "limit": 100
}

try:
    response = requests.get(location_url, headers=headers, params=params)
    response.raise_for_status()
    locations = response.json().get("results", [])
    print(f"Found {len(locations)} matching locations in Pakistan.\n")
except Exception as e:
    print(f"\n❌ ERROR: Failed to fetch locations: {e}\n")
    sys.exit(1)

if not locations:
    print("⚠️  No Pakistan locations returned. OpenAQ coverage in Pakistan is "
          "sparse — mainly Karachi and Lahore. Double-check your API key and "
          "try again, or widen to nearby countries if you need more stations.")

# Initialize CSV file only after confirming network works
with open(CSV_FILE, "w", newline="", encoding="utf-8") as csv_file:
    writer = csv.writer(csv_file)
    writer.writerow([
        "location_id", "station_name", "city", "country_code", "latitude", "longitude",
        "sensor_id", "pollutant_type", "unit", "latest_value", "latest_datetime",
        "historical_value", "historical_datetime"
    ])

# =====================================================
# ITERATE THROUGH STATIONS WITH RATE LIMIT BUFFERING
# =====================================================
for location in locations:
    location_id = location.get("id")
    station_name = location.get("name")
    city = location.get("locality", "Unknown")
    country = location.get("country", {}).get("code", "PK")

    coords = location.get("coordinates", {})
    latitude = coords.get("latitude", "")
    longitude = coords.get("longitude", "")

    print(f"Processing Station: {station_name} (ID: {location_id})")
    time.sleep(1.0)

    # STEP 2: GET SENSORS FOR THIS SPECIFIC LOCATION (includes "latest" inline)
    sensor_url = f"{BASE_URL}/locations/{location_id}/sensors"
    try:
        sensor_response = requests.get(sensor_url, headers=headers)
        sensor_response.raise_for_status()
        sensors = sensor_response.json().get("results", [])
    except Exception as e:
        print(f"  Error pulling sensors for location {location_id}: {e}")
        continue

    for sensor in sensors:
        sensor_id = sensor.get("id")

        param_info = sensor.get("parameter", {})
        pollutant = param_info.get("name")
        unit = param_info.get("units")

        latest_info = sensor.get("latest")
        latest_value = ""
        latest_datetime = ""

        if latest_info is not None:
            latest_value = latest_info.get("value", "")
            dt_obj = latest_info.get("datetime")
            if dt_obj is not None:
                latest_datetime = dt_obj.get("utc", "")

        # STEP 4: OPTIONAL HISTORICAL PULL (LAST 24H)
        historical_value = ""
        historical_datetime = ""

        time.sleep(1.0)

        date_to = datetime.now(timezone.utc)
        date_from = date_to - timedelta(days=1)

        history_url = f"{BASE_URL}/sensors/{sensor_id}/measurements"
        history_params = {
            "date_from": date_from.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "date_to": date_to.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "limit": 1
        }

        try:
            history_response = requests.get(history_url, headers=headers, params=history_params)
            if history_response.status_code == 200:
                history_results = history_response.json().get("results", [])
                if history_results:
                    historical_value = history_results[0].get("value", "")
                    period = history_results[0].get("period", {})
                    datetime_from = period.get("datetimeFrom", {})
                    historical_datetime = datetime_from.get("utc", "")
        except Exception:
            pass

        row = {
            "location_id": location_id,
            "station_name": station_name,
            "city": city,
            "country_code": country,
            "latitude": latitude,
            "longitude": longitude,
            "sensor_id": sensor_id,
            "pollutant_type": pollutant,
            "unit": unit,
            "latest_value": latest_value,
            "latest_datetime": latest_datetime,
            "historical_value": historical_value,
            "historical_datetime": historical_datetime,
        }

        with open(CSV_FILE, "a", newline="", encoding="utf-8") as csv_file:
            writer = csv.writer(csv_file)
            writer.writerow(list(row.values()))

        # Load into Snowflake Bronze (RAW.OPENAQ_RAW) as we go
        insert_row_to_snowflake(sf_conn, row)

if sf_conn is not None:
    sf_conn.close()

print("\nOpenAQ ingestion run completed successfully!")
print("Clean dataset saved as: openaq_pakistan_data.csv")
