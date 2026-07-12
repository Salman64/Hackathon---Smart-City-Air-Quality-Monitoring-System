import random
import math
import time
import os
import pandas as pd
from datetime import datetime, timezone
from dotenv import load_dotenv

# =====================================================
# SNOWFLAKE CONNECTION (config lives in .env, never hardcode)
# =====================================================
load_dotenv()

SNOWFLAKE_CONFIG = {
    "user": os.getenv("SNOWFLAKE_USER"),
    "password": os.getenv("SNOWFLAKE_PASSWORD"),
    "account": os.getenv("SNOWFLAKE_ACCOUNT"),
    "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
    "database": os.getenv("SNOWFLAKE_DATABASE", "SMART_CITY_AQI"),
    "schema": os.getenv("SNOWFLAKE_SCHEMA", "RAW"),
}

INSERT_SQL = """
    INSERT INTO RAW.IOT_READINGS
        (sensor_id, city, zone_type, pm25, pm10, co2_ppm, temperature_c,
         humidity_pct, wind_speed_kmh, aqi_value, severity, recorded_at)
    VALUES
        (%(sensor_id)s, %(city)s, %(zone_type)s, %(pm25)s, %(pm10)s,
         %(co2_ppm)s, %(temperature_c)s, %(humidity_pct)s, %(wind_speed_kmh)s,
         %(aqi_value)s, %(severity)s, %(recorded_at)s)
"""


def get_snowflake_connection():
    """Returns a live connection, or None if Snowflake isn't configured / reachable.
    The simulator keeps running and still writes CSV even if this fails —
    Snowflake being down shouldn't kill your data collection during the hackathon."""
    required = ["user", "password", "account", "warehouse"]
    if any(not SNOWFLAKE_CONFIG[key] for key in required):
        print("⚠️  Snowflake credentials not set in .env — running in CSV-only mode.")
        return None
    try:
        import snowflake.connector
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        print("✅ Connected to Snowflake — inserting into RAW.IOT_READINGS every batch.")
        return conn
    except Exception as e:
        print(f"⚠️  Could not connect to Snowflake ({e}) — running in CSV-only mode.")
        return None


def insert_batch_to_snowflake(conn, batch):
    if conn is None:
        return
    try:
        cur = conn.cursor()
        cur.executemany(INSERT_SQL, batch)
        conn.commit()
        cur.close()
    except Exception as e:
        print(f"⚠️  Snowflake insert failed for this batch: {e}")


# =====================================================
# SENSOR NETWORK
# =====================================================
SENSORS = [
    ("PKS_KHI_IND_01", "Karachi", "industrial"),
    ("PKS_KHI_TRF_02", "Karachi", "traffic"),
    ("PKS_LHR_RES_01", "Lahore", "residential"),
    ("PKS_LHR_IND_02", "Lahore", "industrial"),
    ("PKS_ISB_PRK_01", "Islamabad", "park"),
    ("PKS_ISB_TRF_02", "Islamabad", "traffic"),
    ("PKS_PEW_IND_01", "Peshawar", "industrial"),
    ("PKS_PEW_RES_02", "Peshawar", "residential"),
    ("PKS_MUL_TRF_01", "Multan", "traffic"),
    ("PKS_MUL_PRK_02", "Multan", "park")
]

# =====================================================
# ZONE BASE VALUES
# =====================================================
ZONE_BASE = {
    "industrial":  {"pm25": (80, 120),  "co2": (600, 900), "temp": (30, 42)},
    "traffic":     {"pm25": (55, 80),   "co2": (500, 700), "temp": (28, 40)},
    "residential": {"pm25": (25, 50),   "co2": (420, 500), "temp": (25, 38)},
    "park":        {"pm25": (8, 20),    "co2": (400, 430), "temp": (22, 35)}
}

# =====================================================
# EPA AQI BREAKPOINTS (CONTINUOUS FLOATS)
# =====================================================
AQI_BREAKPOINTS = [
    (0.0, 12.0, 0, 50, "GOOD"),
    (12.0, 35.4, 51, 100, "MODERATE"),
    (35.4, 55.4, 101, 150, "UNHEALTHY FOR SENSITIVE"),
    (55.4, 150.4, 151, 200, "UNHEALTHY"),
    (150.4, 250.4, 201, 300, "VERY UNHEALTHY"),
    (250.4, 500.4, 301, 500, "HAZARDOUS")
]


def add_noise(value, percent=0.15):
    noise = random.uniform(-percent, percent)
    return value * (1 + noise)


def time_multiplier():
    hour = datetime.now().hour
    return 1.0 + 0.3 * math.sin((hour - 8) * math.pi / 12)


def calculate_aqi(pm25):
    pm25 = min(pm25, 500.4)
    for C_lo, C_hi, I_lo, I_hi, severity in AQI_BREAKPOINTS:
        if C_lo <= pm25 <= C_hi:
            aqi = ((I_hi - I_lo) / (C_hi - C_lo)) * (pm25 - C_lo) + I_lo
            return round(aqi), severity
    return 500, "HAZARDOUS"


def generate_sensor_reading(sensor):
    sensor_id, city, zone = sensor
    base = ZONE_BASE[zone]
    factor = time_multiplier()

    pm25 = add_noise(random.uniform(*base["pm25"]) * factor)
    co2 = add_noise(random.uniform(*base["co2"]) * factor)
    temperature = add_noise(random.uniform(*base["temp"]), percent=0.05)

    if random.random() < 0.15:
        pm25 *= random.uniform(2.5, 4.0)

    pm25 = round(min(max(pm25, 0.0), 500.0), 2)
    pm10 = round(random.uniform(pm25, min(pm25 * 1.8, 600.0)), 2)
    co2 = round(min(max(co2, 400.0), 2000.0), 2)
    temperature = round(min(max(temperature, 15.0), 45.0), 2)

    humidity = round(random.uniform(10, 90), 2)
    wind_speed = round(random.uniform(0, 60), 2)

    aqi, severity = calculate_aqi(pm25)

    return {
        "sensor_id": sensor_id,
        "city": city,
        "zone_type": zone,
        "pm25": pm25,
        "pm10": pm10,
        "co2_ppm": co2,
        "temperature_c": temperature,
        "humidity_pct": humidity,
        "wind_speed_kmh": wind_speed,
        "aqi_value": aqi,
        "severity": severity,
        "recorded_at": datetime.now(timezone.utc).isoformat()
    }


# =====================================================
# MAIN LOOP
# =====================================================
CSV_FILE = "iot_sensor_data.csv"

print("Starting IoT Air Quality Simulator...")
print("Press CTRL+C to stop.\n")

sf_conn = get_snowflake_connection()

try:
    while True:
        batch = []
        for sensor in SENSORS:
            reading = generate_sensor_reading(sensor)
            batch.append(reading)

            if "UNHEALTHY" in reading["severity"] or reading["severity"] == "HAZARDOUS":
                print(f"⚠️ ALERT [{reading['severity']}] Sensor: {reading['sensor_id']} | PM2.5: {reading['pm25']} | AQI: {reading['aqi_value']}")

        # Save to local CSV
        df = pd.DataFrame(batch)
        df.to_csv(CSV_FILE, mode="a", header=not os.path.exists(CSV_FILE), index=False)

        # Insert directly into Snowflake RAW.IOT_READINGS
        insert_batch_to_snowflake(sf_conn, batch)

        print(f"[{datetime.now()}] {len(batch)} records buffered — saved to CSV"
              f"{' and Snowflake' if sf_conn else ''}.")

        time.sleep(10)

except KeyboardInterrupt:
    print("\nSimulator safely stopped.")
finally:
    if sf_conn is not None:
        sf_conn.close()
