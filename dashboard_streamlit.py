"""
Streamlit Dashboard — Stage 4 (Option A)
Queries ANALYTICS.CITY_DAILY and CLEAN.AQI_CLEAN directly from Snowflake.

Run with:
    streamlit run dashboard_streamlit.py
"""

import os
from datetime import datetime, timedelta, timezone

import pandas as pd
import streamlit as st
import snowflake.connector
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(page_title="Pakistan Smart City AQI", layout="wide")

SNOWFLAKE_CONFIG = {
    "user": os.getenv("SNOWFLAKE_USER"),
    "password": os.getenv("SNOWFLAKE_PASSWORD"),
    "account": os.getenv("SNOWFLAKE_ACCOUNT"),
    "warehouse": os.getenv("SNOWFLAKE_WAREHOUSE"),
    "database": os.getenv("SNOWFLAKE_DATABASE", "SMART_CITY_AQI"),
    "schema": os.getenv("SNOWFLAKE_SCHEMA", "ANALYTICS"),
}

SEVERITY_COLORS = {
    "LOW": "#2ecc71",       # green
    "MEDIUM": "#f1c40f",    # yellow
    "HIGH": "#e67e22",      # red/orange
    "CRITICAL": "#8e44ad",  # purple
}


@st.cache_resource
def get_connection():
    return snowflake.connector.connect(**SNOWFLAKE_CONFIG)


@st.cache_data(ttl=30)
def load_city_daily():
    conn = get_connection()
    return pd.read_sql(
        "SELECT * FROM ANALYTICS.CITY_DAILY WHERE report_date = CURRENT_DATE() ORDER BY city",
        conn,
    )


@st.cache_data(ttl=30)
def load_recent_sensor_trend(hours=6):
    conn = get_connection()
    query = f"""
        SELECT sensor_id, city, recorded_at, aqi_value, health_risk
        FROM CLEAN.AQI_CLEAN
        WHERE source = 'iot_simulator'
          AND recorded_at >= DATEADD(hour, -{hours}, CURRENT_TIMESTAMP())
        ORDER BY recorded_at
    """
    return pd.read_sql(query, conn)


@st.cache_data(ttl=30)
def load_latest_readings(limit=50):
    conn = get_connection()
    query = f"""
        SELECT source, city, sensor_id, pm25, aqi_value, aqi_category, health_risk, recorded_at
        FROM CLEAN.AQI_CLEAN
        ORDER BY recorded_at DESC
        LIMIT {limit}
    """
    return pd.read_sql(query, conn)


st.title("🌫️ Pakistan Smart City Air Quality Dashboard")
st.caption("Comparing simulated IoT sensor readings against OpenAQ reference stations — refreshes every 30s")

try:
    city_daily = load_city_daily()
    trend = load_recent_sensor_trend()
    latest = load_latest_readings()
except Exception as e:
    st.error(f"Couldn't connect to Snowflake: {e}")
    st.stop()

if city_daily.empty:
    st.warning("No data yet for today. Make sure the simulator and ETL pipeline have run.")
    st.stop()

# =====================================================================
# METRIC CARDS
# =====================================================================
col1, col2, col3 = st.columns(3)

highest_city_row = city_daily.loc[city_daily["AVG_AQI"].idxmax()]
total_readings = int(city_daily["READING_COUNT"].sum())
critical_pct = 0.0
if not latest.empty:
    critical_pct = (latest["HEALTH_RISK"] == "CRITICAL").mean() * 100

col1.metric("Highest AQI City", highest_city_row["CITY"], f"{highest_city_row['AVG_AQI']:.0f} avg AQI")
col2.metric("Total Readings Today", f"{total_readings:,}")
col3.metric("% CRITICAL Readings (recent)", f"{critical_pct:.1f}%")

st.divider()

# =====================================================================
# BAR CHART — average AQI per city today
# =====================================================================
st.subheader("Average AQI by City — Today")
st.bar_chart(city_daily.set_index("CITY")["AVG_AQI"])

# =====================================================================
# LINE CHART — AQI trend per sensor, last 6 hours
# =====================================================================
st.subheader("AQI Trend per Sensor — Last 6 Hours")
if trend.empty:
    st.info("No IoT readings in the last 6 hours yet.")
else:
    pivot = trend.pivot_table(index="RECORDED_AT", columns="SENSOR_ID", values="AQI_VALUE")
    st.line_chart(pivot)

# =====================================================================
# COLOR-CODED SEVERITY TABLE
# =====================================================================
st.subheader("Latest Readings")

def badge(risk):
    color = SEVERITY_COLORS.get(risk, "#95a5a6")
    return f'<span style="background-color:{color};color:white;padding:2px 8px;border-radius:10px;font-size:12px;">{risk or "N/A"}</span>'

display_df = latest.copy()
display_df["severity_badge"] = display_df["HEALTH_RISK"].apply(badge)
display_cols = ["SOURCE", "CITY", "SENSOR_ID", "PM25", "AQI_VALUE", "AQI_CATEGORY", "severity_badge", "RECORDED_AT"]
st.write(
    display_df[display_cols].to_html(escape=False, index=False),
    unsafe_allow_html=True,
)
