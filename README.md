# Pakistan Smart City AQI Pipeline

End-to-end pipeline comparing simulated IoT air-quality sensors against real
OpenAQ reference data across five Pakistani cities, using a Bronze/Silver/Gold
architecture in Snowflake.

## Files

| File | Stage | What it does |
|---|---|---|
| `iot_simulator.py` | 1A | Simulates 10 IoT sensors, writes to CSV + `RAW.IOT_READINGS` |
| `openaq_fetcher.py` | 1B | Pulls real Pakistan station data from OpenAQ v3, writes to CSV + `RAW.OPENAQ_RAW` |
| `snowflake_schema.sql` | 3 | Creates the database/schemas and all Bronze/Silver/Gold tables |
| `etl_pipeline.py` | 2 | Reads both Bronze tables, cleans/combines with pandas, loads Silver, refreshes Gold |
| `dashboard_streamlit.py` | 4 | Streamlit dashboard reading from Gold + Silver |

## 1. Setup

```bash
pip install pandas requests python-dotenv snowflake-connector-python[pandas] streamlit
```

Get a free OpenAQ API key at https://explore.openaq.org/register, then create
a `.env` file in this folder:

```
OPENAQ_API_KEY=your_openaq_key

SNOWFLAKE_USER=your_user
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_ACCOUNT=your_account_identifier
SNOWFLAKE_WAREHOUSE=your_warehouse
SNOWFLAKE_DATABASE=SMART_CITY_AQI
SNOWFLAKE_SCHEMA=RAW
```

**Never commit `.env` to git** — add it to `.gitignore`.

## 2. Create the Snowflake schema

Open a Snowflake worksheet and run all of `snowflake_schema.sql` once. This
creates `SMART_CITY_AQI` with the `RAW`, `CLEAN`, and `ANALYTICS` schemas and
every table the rest of the pipeline expects.

## 3. Run the simulator

```bash
python iot_simulator.py
```

Leave this running (at least 30 minutes) — it generates 10 readings every 10
seconds, writes them to `iot_sensor_data.csv`, and inserts them into
`RAW.IOT_READINGS` if Snowflake credentials are set. Press `Ctrl+C` to stop.

## 4. Run the OpenAQ fetcher

In a separate terminal:

```bash
python openaq_fetcher.py
```

This pulls Pakistan's monitoring stations (mainly Karachi and Lahore — OpenAQ
coverage elsewhere in Pakistan is sparse), writes `openaq_pakistan_data.csv`,
and loads `RAW.OPENAQ_RAW`.

## 5. Run the ETL pipeline

Once both Bronze tables have data:

```bash
python etl_pipeline.py
```

This reads both Bronze tables, validates and cleans them, adds AQI category
and health-risk labels, combines both sources into `CLEAN.AQI_CLEAN`, and
refreshes today's aggregates in `ANALYTICS.CITY_DAILY`. Re-run it any time —
it's a full refresh, so it's safe to run repeatedly during the demo (e.g. every
few minutes while the simulator keeps generating new readings).

## 6. Launch the dashboard

```bash
streamlit run dashboard_streamlit.py
```

Shows:
- Metric cards: highest-AQI city, total readings today, % CRITICAL readings
- Bar chart: average AQI per city today
- Line chart: AQI trend per sensor over the last 6 hours
- Color-coded severity table of the latest readings

## Demo flow (matches the 5-minute submission requirement)

1. Show `snowflake_schema.sql` already run, tables empty.
2. Start `iot_simulator.py` — point out console alerts for UNHEALTHY/HAZARDOUS readings.
3. Run `openaq_fetcher.py` — show the Pakistan station data coming back.
4. Run `etl_pipeline.py` — show row counts moving Bronze → Silver → Gold.
5. Open the Streamlit dashboard and walk through each chart.
