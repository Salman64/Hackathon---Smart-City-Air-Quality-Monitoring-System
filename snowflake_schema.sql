-- =====================================================================
-- SMART_CITY_AQI — Medallion Architecture (Bronze / Silver / Gold)
-- Run this whole script once in a Snowflake worksheet before running
-- any of the Python scripts.
-- =====================================================================

CREATE DATABASE IF NOT EXISTS SMART_CITY_AQI;

CREATE SCHEMA IF NOT EXISTS SMART_CITY_AQI.RAW;        -- Bronze
CREATE SCHEMA IF NOT EXISTS SMART_CITY_AQI.CLEAN;      -- Silver
CREATE SCHEMA IF NOT EXISTS SMART_CITY_AQI.ANALYTICS;  -- Gold

USE DATABASE SMART_CITY_AQI;

-- =====================================================================
-- BRONZE — raw data, as-is from each source
-- =====================================================================

CREATE TABLE IF NOT EXISTS RAW.IOT_READINGS (
    reading_id      NUMBER AUTOINCREMENT PRIMARY KEY,
    sensor_id       VARCHAR(30),
    city            VARCHAR(100),
    zone_type       VARCHAR(30),
    pm25            FLOAT,
    pm10            FLOAT,
    co2_ppm         FLOAT,
    temperature_c   FLOAT,
    humidity_pct    FLOAT,
    wind_speed_kmh  FLOAT,
    aqi_value       FLOAT,
    severity        VARCHAR(30),
    recorded_at     TIMESTAMP_NTZ,
    ingested_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS RAW.OPENAQ_RAW (
    raw_id          NUMBER AUTOINCREMENT PRIMARY KEY,
    location_id     INTEGER,
    station_name    VARCHAR(200),
    city            VARCHAR(100),
    country_code    VARCHAR(5),
    latitude        FLOAT,
    longitude       FLOAT,
    pollutant_type  VARCHAR(20),
    pollutant_value FLOAT,
    unit            VARCHAR(20),
    recorded_at     TIMESTAMP_NTZ,
    ingested_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- =====================================================================
-- SILVER — validated, enriched, deduplicated, combined
-- =====================================================================

CREATE TABLE IF NOT EXISTS CLEAN.AQI_CLEAN (
    clean_id        NUMBER AUTOINCREMENT PRIMARY KEY,
    source          VARCHAR(20),   -- iot_simulator OR openaq_v3
    city            VARCHAR(100),
    sensor_id       VARCHAR(30),   -- NULL for OpenAQ rows
    pm25            FLOAT,
    pm10            FLOAT,
    co2_ppm         FLOAT,
    aqi_value       FLOAT,
    aqi_category    VARCHAR(40),   -- Good / Moderate / Unhealthy etc.
    health_risk     VARCHAR(10),   -- LOW / MEDIUM / HIGH / CRITICAL
    latitude        FLOAT,
    longitude       FLOAT,
    recorded_at     TIMESTAMP_NTZ,
    processed_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- =====================================================================
-- GOLD — daily aggregates per city, powers the dashboard
-- =====================================================================

CREATE TABLE IF NOT EXISTS ANALYTICS.CITY_DAILY (
    daily_id        NUMBER AUTOINCREMENT PRIMARY KEY,
    city            VARCHAR(100),
    report_date     DATE,
    avg_aqi         FLOAT,
    max_aqi         FLOAT,
    min_aqi         FLOAT,
    avg_pm25        FLOAT,
    avg_co2         FLOAT,
    dominant_risk   VARCHAR(10),
    reading_count   NUMBER,
    created_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- =====================================================================
-- GOLD REFRESH — run by etl_pipeline.py after every Silver load.
-- Rebuilds CITY_DAILY for today's date only (safe to re-run any time
-- during the demo without creating duplicate rows).
-- =====================================================================

DELETE FROM ANALYTICS.CITY_DAILY
WHERE report_date = CURRENT_DATE();

INSERT INTO ANALYTICS.CITY_DAILY
    (city, report_date, avg_aqi, max_aqi, min_aqi, avg_pm25, avg_co2, dominant_risk, reading_count)
WITH daily_stats AS (
    SELECT
        city,
        CURRENT_DATE()                    AS report_date,
        AVG(aqi_value)                    AS avg_aqi,
        MAX(aqi_value)                    AS max_aqi,
        MIN(aqi_value)                    AS min_aqi,
        AVG(pm25)                         AS avg_pm25,
        AVG(co2_ppm)                      AS avg_co2,
        COUNT(*)                          AS reading_count
    FROM CLEAN.AQI_CLEAN
    WHERE DATE(recorded_at) = CURRENT_DATE()
    GROUP BY city
),
risk_counts AS (
    SELECT
        city,
        health_risk,
        COUNT(*) AS risk_count,
        ROW_NUMBER() OVER (PARTITION BY city ORDER BY COUNT(*) DESC) AS rn
    FROM CLEAN.AQI_CLEAN
    WHERE DATE(recorded_at) = CURRENT_DATE()
      AND health_risk IS NOT NULL
    GROUP BY city, health_risk
)
SELECT
    d.city,
    d.report_date,
    d.avg_aqi,
    d.max_aqi,
    d.min_aqi,
    d.avg_pm25,
    d.avg_co2,
    r.health_risk AS dominant_risk,
    d.reading_count
FROM daily_stats d
LEFT JOIN risk_counts r
    ON d.city = r.city AND r.rn = 1;
