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
        if s_temp is not None:
            soil_temp_by_day[day_str].append(float(s_temp))
        if s_moist is not None:
            soil_moist_by_day[day_str].append(float(s_moist))

    daily = payload["daily"]
    today_warsaw = datetime.now(WARSAW_TZ).date()

    rows = []
    for i, day_str in enumerate(daily["time"]):
        w_date = date.fromisoformat(day_str)
        st_vals = soil_temp_by_day.get(day_str, [])
        sm_vals = soil_moist_by_day.get(day_str, [])

        soil_temp_mean = round(sum(st_vals) / len(st_vals), 2) if st_vals else None
        soil_moist_mean = round(sum(sm_vals) / len(sm_vals), 4) if sm_vals else None

        rows.append(
            (
                w_date,
                daily["temperature_2m_min"][i],
                daily["temperature_2m_max"][i],
                daily["precipitation_sum"][i],
                daily["et0_fao_evapotranspiration"][i],
                daily["wind_gusts_10m_max"][i],
                soil_temp_mean,
                soil_moist_mean,
                daily["weather_code"][i],
                w_date >= today_warsaw,
            )
        )

    upsert_sql = """
        INSERT INTO weather_daily (
            weather_date, temp_min, temp_max, precipitation_mm, et0_mm,
            wind_gusts_max_kmh, soil_temp_6cm_mean, soil_moisture_3_9cm_mean,
            weather_code, is_forecast, fetched_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
        ON CONFLICT (weather_date) DO UPDATE SET
            temp_min = EXCLUDED.temp_min,
            temp_max = EXCLUDED.temp_max,
            precipitation_mm = EXCLUDED.precipitation_mm,
            et0_mm = EXCLUDED.et0_mm,
            wind_gusts_max_kmh = EXCLUDED.wind_gusts_max_kmh,
            soil_temp_6cm_mean = EXCLUDED.soil_temp_6cm_mean,
            soil_moisture_3_9cm_mean = EXCLUDED.soil_moisture_3_9cm_mean,
            weather_code = EXCLUDED.weather_code,
            is_forecast = EXCLUDED.is_forecast,
            fetched_at = NOW();
    """

    conn = get_pg_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.executemany(upsert_sql, rows)
        print(f"Zapisano/zaktualizowano {len(rows)} dni w weather_daily.")
    finally:
        conn.close()


def fetch_and_load_imgw_alerts():
    target_teryt = Variable.get("gardenos_teryt").strip()

    resp = requests.get(IMGW_WARNINGS_URL, timeout=30)
    if resp.status_code == 404:
        print("Brak aktywnych ostrzeżeń IMGW (404).")
        return
    resp.raise_for_status()
    data = resp.json()

    if not isinstance(data, list):
        print(f"Brak aktywnych ostrzeżeń IMGW: {data}")
        return

    matched = []
    for item in data:
        teryts = [str(t).strip() for t in (item.get("teryt") or [])]
        if target_teryt in teryts:
            matched.append(
                (
                    str(item["id"]),
                    item.get("nazwa_zdarzenia", "Ostrzeżenie IMGW"),
                    int(item["stopien"]) if item.get("stopien") else None,
                    int(item["prawdopodobienstwo"])
                    if item.get("prawdopodobienstwo")
                    else None,
                    parse_imgw_dt(item.get("obowiazuje_od")),
                    parse_imgw_dt(item.get("obowiazuje_do")),
                    item.get("tresc"),
                )
            )

    if not matched:
        print(f"Brak ostrzeżeń IMGW dla powiatu {target_teryt}.")
        return

    upsert_sql = """
        INSERT INTO weather_alerts (
            alert_id, event_name, severity, probability,
            valid_from, valid_to, description, fetched_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, NOW())
        ON CONFLICT (alert_id) DO UPDATE SET
            event_name = EXCLUDED.event_name,
            severity = EXCLUDED.severity,
            probability = EXCLUDED.probability,
            valid_from = EXCLUDED.valid_from,
            valid_to = EXCLUDED.valid_to,
            description = EXCLUDED.description,
            fetched_at = NOW();
    """

    conn = get_pg_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.executemany(upsert_sql, matched)
        print(f"Zapisano {len(matched)} ostrzeżeń IMGW dla powiatu {target_teryt}.")
    finally:
        conn.close()


def send_discord_notifications(**context):
    webhook_url = Variable.get("gardenos_discord_webhook_secret").strip()
    dag_run = context.get("dag_run")
    force_summary = bool(dag_run and dag_run.conf and dag_run.conf.get("force_summary"))

    today = datetime.now(WARSAW_TZ).date()
    tomorrow = today + timedelta(days=1)

    messages = []
    notified_alert_ids = []

    conn = get_pg_conn()
    try:
        with conn.cursor() as cur:
            # 1. Nowe ostrzeżenia IMGW (jeszcze niewysłane)
            cur.execute(
                """
                SELECT alert_id, event_name, severity, valid_from, valid_to, description
                FROM weather_alerts
                WHERE notified_at IS NULL
                  AND (valid_to IS NULL OR valid_to >= NOW())
                ORDER BY severity DESC NULLS LAST, valid_from;
                """
            )
            for alert_id, event, sev, v_from, v_to, desc in cur.fetchall():
                notified_alert_ids.append(alert_id)
                v_to_txt = (
                    v_to.astimezone(WARSAW_TZ).strftime("%d.%m %H:%M")
                    if v_to
                    else "brak danych"
                )
                short_desc = (desc or "")[:280]
                messages.append(
                    f"⚠️ **Dzie-nie-nie-UWAGA!!!** **IMGW (st. {sev or '?'}) — {event}**\n"
                    f"Ważne do: {v_to_txt}\n{short_desc}"
                )

            # 2. Przymrozek dzisiaj lub jutro (<= 2°C)
            cur.execute(
                """
                SELECT weather_date, temp_min, temp_max, precipitation_mm, soil_temp_6cm_mean
                FROM weather_daily
                WHERE weather_date IN (%s, %s)
                ORDER BY weather_date;
                """,
                (today, tomorrow),
            )
            forecast_rows = cur.fetchall()
            for w_date, t_min, t_max, precip, soil_t in forecast_rows:
                if t_min is not None and float(t_min) <= 2.0:
                    day_lbl = "Dzisiaj" if w_date == today else "Jutro"
                    messages.append(
                        f"🥶 **Dzieńdobry.** **Alert przymrozkowy ({day_lbl}, {w_date.strftime('%d.%m')}):** "
                        f"min. **{float(t_min):.1f}°C** (max {float(t_max):.1f}°C)"
                    )

            # 3. Deficyt wody z ostatnich 3 dni (aktywny w sezonie: kwiecień–wrzesień)
            if 3 <= today.month <= 10:
                cur.execute(
                    """
                    SELECT COALESCE(SUM(water_balance_mm), 0)
                    FROM weather_daily
                    WHERE weather_date BETWEEN %s AND %s;
                    """,
                    (today - timedelta(days=3), today - timedelta(days=1)),
                )
                bal_3d = float(cur.fetchone()[0])
                today_precip = (
                    float(forecast_rows[0][3])
                    if forecast_rows and forecast_rows[0][3] is not None
                    else 0.0
                )
                deficit_threshold = -6.0 if today.month in (3, 10) else -10.0
                if bal_3d < deficit_threshold and today_precip < 2.0:
                    messages.append(
                        f"💧 **Dzieńdobry.** **Przypomnienie o podlewaniu:** bilans wodny z 3 dni to "
                        f"**{bal_3d:.1f} mm**, a na dziś prognoza opadów to {today_precip:.1f} mm."
                    )

            # 4. Niedzielne podsumowanie zadań z Planera na nadchodzący tydzień
            if today.weekday() == 6 or force_summary:
                next_week_date = today + timedelta(days=1)
                iso_year, iso_week, _ = next_week_date.isocalendar()
                cur.execute(
                    """
                    SELECT target_label, action
                    FROM planner_tasks
                    WHERE year = %s
                      AND NOT is_done
                      AND %s BETWEEN week_start AND week_end
                    ORDER BY id;
                    """,
                    (iso_year, iso_week),
                )
                week_tasks = cur.fetchall()
                if week_tasks:
                    lines = [f"• **{t}** — {a}" for t, a in week_tasks]
                    messages.append(
                        f"📋 **Dzieńdobry.** To ja, Midgu. **Planer na tydzień T{iso_week} ({iso_year}):**\n"
                        + "\n".join(lines)
                    )

            # Raport testowy przy ręcznym uruchomieniu z {"force_summary": true}
            if force_summary and forecast_rows:
                w_date, t_min, t_max, precip, soil_t = forecast_rows[0]
                soil_txt = f"{float(soil_t):.1f}°C" if soil_t is not None else "brak"
                messages.append(
                    f"🌤️ **Raport testowy GardenOS ({w_date.strftime('%d.%m.%Y')}):**\n"
                    f"Temp: {float(t_min):.1f}°C .. {float(t_max):.1f}°C | "
                    f"Opady: {float(precip):.1f} mm | Gleba (6 cm): {soil_txt}"
                )

            if not messages:
                print("Brak alertów do wysłania na Discorda.")
                return

            full_text = "\n\n".join(messages)
            if len(full_text) > 1950:
                full_text = full_text[:1950] + "\n..."

            resp = requests.post(
                webhook_url, json={"content": full_text}, timeout=15
            )
            resp.raise_for_status()
            print("Wysłano powiadomienie na Discorda.")

            if notified_alert_ids:
                cur.execute(
                    """
                    UPDATE weather_alerts
                    SET notified_at = NOW()
                    WHERE alert_id = ANY(%s);
                    """,
                    (notified_alert_ids,),
                )
                conn.commit()
    finally:
        conn.close()


default_args = {
    "owner": "gardenos",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="gardenos_weather_and_alerts",
    default_args=default_args,
    description="Pobiera pogodę (Open-Meteo), ostrzeżenia IMGW i wysyła alerty na Discorda",
    schedule="0 6 * * *",
    start_date=datetime(2027, 1, 1),
    catchup=False,
    tags=["gardenos", "weather", "discord"],
) as dag:
    t_open_meteo = PythonOperator(
        task_id="fetch_open_meteo",
        python_callable=fetch_and_load_open_meteo,
    )

    t_imgw = PythonOperator(
        task_id="fetch_imgw_alerts",
        python_callable=fetch_and_load_imgw_alerts,
    )

    t_discord = PythonOperator(
        task_id="send_discord_notifications",
        python_callable=send_discord_notifications,
    )

    [t_open_meteo, t_imgw] >> t_discord