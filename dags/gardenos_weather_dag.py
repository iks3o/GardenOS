from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Optional

import psycopg2
import requests
from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from dateutil.tz import gettz

WARSAW_TZ = gettz("Europe/Warsaw")
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
IMGW_WARNINGS_URL = "https://danepubliczne.imgw.pl/api/data/warningsmeteo"


def get_pg_conn():
    conn = BaseHook.get_connection("gardenos_db")
    return psycopg2.connect(
        host=conn.host,
        port=conn.port or 5432,
        dbname=conn.schema or "gardenos",
        user=conn.login,
        password=conn.password,
    )


def parse_imgw_dt(raw: Optional[str]) -> Optional[datetime]:
    if not raw:
        return None
    try:
        return datetime.strptime(raw.strip(), "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=WARSAW_TZ
        )
    except ValueError:
        return None


def fetch_and_load_open_meteo():
    lat = float(Variable.get("gardenos_lat").strip().replace(",", "."))
    lon = float(Variable.get("gardenos_lon").strip().replace(",", "."))

    params = {
        "latitude": lat,
        "longitude": lon,
        "timezone": "Europe/Warsaw",
        "past_days": 3,
        "forecast_days": 7,
        "daily": ",".join(
            [
                "temperature_2m_min",
                "temperature_2m_max",
                "precipitation_sum",
                "et0_fao_evapotranspiration",
                "wind_gusts_10m_max",
                "weather_code",
            ]
        ),
        "hourly": "soil_temperature_6cm,soil_moisture_3_to_9cm",
    }

    resp = requests.get(OPEN_METEO_URL, params=params, timeout=30)
    resp.raise_for_status()
    payload = resp.json()

    hourly = payload.get("hourly", {})
    soil_temp_by_day = defaultdict(list)
    soil_moist_by_day = defaultdict(list)

    for ts, s_temp, s_moist in zip(
        hourly.get("time", []),
        hourly.get("soil_temperature_6cm", []),
        hourly.get("soil_moisture_3_to_9cm", []),
    ):
        day_str = ts[:10]