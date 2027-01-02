import time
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

COLOR_RED = 0xE74C3C
COLOR_ORANGE = 0xF39C12
COLOR_BLUE = 0x3498DB
COLOR_GREEN = 0x2ECC71
COLOR_PURPLE = 0x9B59B6
COLOR_TEAL = 0x1ABC9C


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


def can_send_alert(cur, alert_key: str, cooldown_days: Optional[int] = None) -> bool:
    cur.execute(
        "SELECT last_sent_at FROM alert_history WHERE alert_key = %s;",
        (alert_key,),
    )
    row = cur.fetchone()
    if not row:
        return True
    if cooldown_days is None:
        return False
    return (datetime.now(WARSAW_TZ) - row[0]) >= timedelta(days=cooldown_days)


def make_embed(
    title: str, description: Optional[str], color: int, fields=None
) -> dict:
    embed = {
        "title": title[:256],
        "color": color,
    }
    if description:
        embed["description"] = description[:4000]
    if fields:
        embed["fields"] = fields
    return embed


def send_embeds_to_discord(webhook_url: str, greeting: str, embeds: list):
    if not embeds:
        return
    # Discord pozwala maksymalnie na 10 kart (embeds) w jednej wiadomości
    for i in range(0, len(embeds), 10):
        payload = {"embeds": embeds[i : i + 10]}
        if i == 0:
            payload["content"] = greeting
        else:
            time.sleep(0.5)
        resp = requests.post(webhook_url, json=payload, timeout=15)
        resp.raise_for_status()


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
        "hourly": (
            "soil_temperature_6cm,soil_moisture_3_to_9cm,"
            "relative_humidity_2m,wind_speed_10m"
        ),
    }

    resp = requests.get(OPEN_METEO_URL, params=params, timeout=30)
    resp.raise_for_status()
    payload = resp.json()

    hourly = payload.get("hourly", {})
    times = hourly.get("time", [])
    soil_temps = hourly.get("soil_temperature_6cm", [])
    soil_moists = hourly.get("soil_moisture_3_to_9cm", [])
    humidities = hourly.get("relative_humidity_2m", [])
    wind_speeds = hourly.get("wind_speed_10m", [])

    soil_temp_by_day = defaultdict(list)
    soil_moist_by_day = defaultdict(list)
    humidity_by_day = defaultdict(list)
    wind_speed_by_day = defaultdict(list)

    for idx, ts in enumerate(times):
        day_str = ts[:10]
        hour = int(ts[11:13])
        if idx < len(soil_temps) and soil_temps[idx] is not None:
            soil_temp_by_day[day_str].append(float(soil_temps[idx]))
        if idx < len(soil_moists) and soil_moists[idx] is not None:
            soil_moist_by_day[day_str].append(float(soil_moists[idx]))
        if idx < len(humidities) and humidities[idx] is not None:
            humidity_by_day[day_str].append(float(humidities[idx]))
        if (
            6 <= hour <= 20
            and idx < len(wind_speeds)
            and wind_speeds[idx] is not None
        ):
            wind_speed_by_day[day_str].append(float(wind_speeds[idx]))

    daily = payload["daily"]
    today_warsaw = datetime.now(WARSAW_TZ).date()

    rows = []
    for i, day_str in enumerate(daily["time"]):
        w_date = date.fromisoformat(day_str)
        st_vals = soil_temp_by_day.get(day_str, [])
        sm_vals = soil_moist_by_day.get(day_str, [])
        hum_vals = humidity_by_day.get(day_str, [])
        ws_vals = wind_speed_by_day.get(day_str, [])

        soil_temp_mean = round(sum(st_vals) / len(st_vals), 2) if st_vals else None
        soil_moist_mean = round(sum(sm_vals) / len(sm_vals), 4) if sm_vals else None
        humidity_mean = round(sum(hum_vals) / len(hum_vals), 2) if hum_vals else None
        wind_speed_mean = round(sum(ws_vals) / len(ws_vals), 2) if ws_vals else None

        rows.append(
            (
                w_date,
                daily["temperature_2m_min"][i],
                daily["temperature_2m_max"][i],
                daily["precipitation_sum"][i],
                daily["et0_fao_evapotranspiration"][i],
                daily["wind_gusts_10m_max"][i],
                wind_speed_mean,
                soil_temp_mean,
                soil_moist_mean,
                humidity_mean,
                daily["weather_code"][i],
                w_date >= today_warsaw,
            )
        )

    upsert_sql = """
        INSERT INTO weather_daily (
            weather_date, temp_min, temp_max, precipitation_mm, et0_mm,
            wind_gusts_max_kmh, wind_speed_mean_kmh, soil_temp_6cm_mean,
            soil_moisture_3_9cm_mean, humidity_mean, weather_code,
            is_forecast, fetched_at
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
        ON CONFLICT (weather_date) DO UPDATE SET
            temp_min = EXCLUDED.temp_min,
            temp_max = EXCLUDED.temp_max,
            precipitation_mm = EXCLUDED.precipitation_mm,
            et0_mm = EXCLUDED.et0_mm,
            wind_gusts_max_kmh = EXCLUDED.wind_gusts_max_kmh,
            wind_speed_mean_kmh = EXCLUDED.wind_speed_mean_kmh,
            soil_temp_6cm_mean = EXCLUDED.soil_temp_6cm_mean,
            soil_moisture_3_9cm_mean = EXCLUDED.soil_moisture_3_9cm_mean,
            humidity_mean = EXCLUDED.humidity_mean,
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
    alert_webhook = Variable.get("gardenos_discord_webhook_secret").strip()
    reports_webhook = (
        Variable.get("gardenos_discord_reports_webhook_secret", default_var="").strip()
        or alert_webhook
    )
    delicate_plants_enabled = Variable.get(
        "gardenos_wind_delicate_alert", default_var="false"
    ).strip().lower() in ("true", "1", "yes", "tak")

    dag_run = context.get("dag_run")
    force_summary = bool(dag_run and dag_run.conf and dag_run.conf.get("force_summary"))

    today = datetime.now(WARSAW_TZ).date()
    tomorrow = today + timedelta(days=1)

    alert_embeds = []
    report_embeds = []
    notified_alert_ids = []
    sent_alert_keys = []
    has_urgent = False

    conn = get_pg_conn()
    try:
        with conn.cursor() as cur:
            # --- KANAŁ ALERTÓW ---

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
                has_urgent = True
                notified_alert_ids.append(alert_id)
                v_to_txt = (
                    v_to.astimezone(WARSAW_TZ).strftime("%d.%m %H:%M")
                    if v_to
                    else "brak danych"
                )
                short_desc = (desc or "")[:600]
                alert_embeds.append(
                    make_embed(
                        title=f"⚠️ IMGW (st. {sev or '?'}) — {event}",
                        description=f"Ważne do: **{v_to_txt}**\n{short_desc}",
                        color=COLOR_RED,
                    )
                )

            # Pobranie prognozy na dzisiaj i jutro
            cur.execute(
                """
                SELECT weather_date, temp_min, temp_max, precipitation_mm,
                       wind_gusts_max_kmh, wind_speed_mean_kmh,
                       soil_temp_6cm_mean, humidity_mean
                FROM weather_daily
                WHERE weather_date IN (%s, %s)
                ORDER BY weather_date;
                """,
                (today, tomorrow),
            )
            forecast_rows = cur.fetchall()
            forecast_by_date = {row[0]: row for row in forecast_rows}
            today_row = forecast_by_date.get(today)
            tomorrow_row = forecast_by_date.get(tomorrow)

            # 2. Przymrozki (marzec–listopad: <= 2°C) lub silny mróz (grudzień–luty: <= -10°C)
            is_winter = today.month in (12, 1, 2)
            frost_threshold = -10.0 if is_winter else 2.0
            frost_title = "Alert silnego mrozu" if is_winter else "Alert przymrozkowy"
            frost_tip = "\nSprawdź okrycia wrażliwych roślin." if is_winter else ""

            for w_date, t_min, t_max, precip, wind_g, wind_avg, soil_t, hum in forecast_rows:
                if t_min is not None and float(t_min) <= frost_threshold:
                    day_lbl = "Dzisiaj" if w_date == today else "Jutro"
                    t_max_txt = f"{float(t_max):.1f}°C" if t_max is not None else "brak"
                    alert_embeds.append(
                        make_embed(
                            title=f"🥶 {frost_title} ({day_lbl}, {w_date.strftime('%d.%m')})",
                            description=(
                                f"Min. **{float(t_min):.1f}°C** "
                                f"(max {t_max_txt}){frost_tip}"
                            ),
                            color=COLOR_BLUE,
                        )
                    )

            # 3. Trzystopniowy alert wiatrowy (50 km/h maj–wrzesień; mroźny wiatr poza sezonem; 70 / 90+ cały rok)
            for w_date, t_min, t_max, precip, wind_g, wind_avg, soil_t, hum in forecast_rows:
                if wind_g is None and wind_avg is None:
                    continue
                day_lbl = "Dzisiaj" if w_date == today else "Jutro"
                date_txt = w_date.strftime("%d.%m")
                gust_val = float(wind_g) if wind_g is not None else 0.0
                avg_val = float(wind_avg) if wind_avg is not None else 0.0
                gust_txt = f"{gust_val:.0f} km/h" if wind_g is not None else "brak"
                avg_txt = f"{avg_val:.1f} km/h" if wind_avg is not None else "brak"

                if gust_val >= 90.0:
                    has_urgent = True
                    alert_embeds.append(
                        make_embed(
                            title=f"🌪️ Alarm krytyczny: Wichura ({day_lbl}, {date_txt})",
                            description=(
                                f"Porywy do **{gust_txt}** (śr. w dzień: {avg_txt}).\n"
                                f"Ryzyko poważnych uszkodzeń drzew i słabiej zakotwiczonych obiektów. "
                                f"Przenieś wszystko, co może odlecieć, i unikaj prac pod drzewami."
                            ),
                            color=COLOR_RED,
                        )
                    )
                elif gust_val >= 70.0 or avg_val >= 55.0:
                    has_urgent = True
                    alert_embeds.append(
                        make_embed(
                            title=f"🚨 Alert pilny: Silny wiatr ({day_lbl}, {date_txt})",
                            description=(
                                f"Porywy do **{gust_txt}** (śr. w dzień: {avg_txt}).\n"
                                f"Ryzyko łamania gałęzi, uszkodzeń folii i przesunięcia konstrukcji. "
                                f"Przełóż prace pod drzewami."
                            ),
                            color=COLOR_RED,
                        )
                    )
                elif 5 <= w_date.month <= 9 and gust_val >= 50.0:
                    alert_embeds.append(
                        make_embed(
                            title=f"💨 Zabezpiecz ogród ({day_lbl}, {date_txt})",
                            description=(
                                f"Porywy do **{gust_txt}** (śr. w dzień: {avg_txt}).\n"
                                f"Zamknij drzwi i okna w szklarni/tunelu, zwiń parasol, "
                                f"podeprzyj wysokie byliny i przenieś lekkie donice."
                            ),
                            color=COLOR_ORANGE,
                        )
                    )
                elif (
                    delicate_plants_enabled
                    and 5 <= w_date.month <= 9
                    and gust_val >= 35.0
                ):
                    alert_embeds.append(
                        make_embed(
                            title=f"🍃 Delikatne rośliny / taras ({day_lbl}, {date_txt})",
                            description=(
                                f"Porywy do **{gust_txt}**.\n"
                                f"Sprawdź wysokie pomidory, młode sadzonki, lekką rozsadę "
                                f"i donice na nieosłoniętym balkonie."
                            ),
                            color=COLOR_PURPLE,
                        )
                    )
                elif (
                    w_date.month not in (5, 6, 7, 8, 9)
                    and gust_val >= 50.0
                    and t_min is not None
                    and float(t_min) <= -5.0
                ):
                    alert_embeds.append(
                        make_embed(
                            title=f"🥶💨 Mroźny wiatr ({day_lbl}, {date_txt})",
                            description=(
                                f"Porywy do **{gust_txt}** przy min. **{float(t_min):.1f}°C**.\n"
                                f"Sprawdź, czy agrowłóknina i okrycia wrażliwych roślin są dobrze dociśnięte."
                            ),
                            color=COLOR_BLUE,
                        )
                    )

            # 4. Deficyt wody z ostatnich 3 dni (sezon: marzec–październik)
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
                    float(today_row[3])
                    if today_row and today_row[3] is not None
                    else 0.0
                )
                deficit_threshold = -6.0 if today.month in (3, 10) else -10.0
                if bal_3d < deficit_threshold and today_precip < 2.0:
                    alert_embeds.append(
                        make_embed(
                            title="💧 Przypomnienie o podlewaniu",
                            description=(
                                f"Bilans wodny z 3 dni: **{bal_3d:.1f} mm**\n"
                                f"Prognoza opadów na dziś: **{today_precip:.1f} mm**"
                            ),
                            color=COLOR_BLUE,
                        )
                    )

            # 5. Wiosenne kamienie milowe temperatury gleby (luty–czerwiec, raz na sezon)
            if 2 <= today.month <= 6:
                cur.execute(
                    """
                    SELECT AVG(soil_temp_6cm_mean), COUNT(soil_temp_6cm_mean)
                    FROM weather_daily
                    WHERE weather_date BETWEEN %s AND %s;
                    """,
                    (today - timedelta(days=2), today),
                )
                avg_soil, soil_cnt = cur.fetchone()
                if avg_soil is not None and soil_cnt >= 3:
                    avg_soil_f = float(avg_soil)
                    milestones = [
                        (5.0, "5", "rzodkiewkę, marchew, groszek i szpinak"),
                        (10.0, "10", "fasolkę, buraki i kukurydzę"),
                        (15.0, "15", "ogórki, cukinię, pomidory i ciepłolubne do gruntu"),
                    ]
                    for thresh, tag, plants in milestones:
                        key = f"soil_milestone_{tag}_{today.year}"
                        if avg_soil_f >= thresh and can_send_alert(cur, key):
                            sent_alert_keys.append(key)
                            alert_embeds.append(
                                make_embed(
                                    title=f"🌱 Gleba przekroczyła {tag}°C!",
                                    description=(
                                        f"Średnia z 3 dni (6 cm): **{avg_soil_f:.1f}°C**\n"
                                        f"Można już siać/sadzić: {plants}."
                                    ),
                                    color=COLOR_GREEN,
                                )
                            )

            # 6. Ryzyko chorób grzybowych / zarazy (czerwiec–wrzesień, maks. raz na 3 dni)
            if 6 <= today.month <= 9:
                cur.execute(
                    """
                    SELECT COUNT(*)
                    FROM weather_daily
                    WHERE weather_date BETWEEN %s AND %s
                      AND humidity_mean >= 80
                      AND precipitation_mm >= 1.0
                      AND temp_max BETWEEN 15 AND 28
                      AND temp_min >= 10;
                    """,
                    (today - timedelta(days=3), today - timedelta(days=1)),
                )
                risky_days = int(cur.fetchone()[0])
                if risky_days >= 2 and can_send_alert(cur, "fungal_risk", cooldown_days=3):
                    has_urgent = True
                    sent_alert_keys.append("fungal_risk")
                    alert_embeds.append(
                        make_embed(
                            title="🍄 Wysokie ryzyko chorób grzybowych",
                            description=(
                                f"Przez **{risky_days} z ostatnich 3 dni** było ciepło, "
                                f"wilgotno (>80%) i deszczowo.\n"
                                f"Przejrzyj dolne liście pomidorów i ogórków."
                            ),
                            color=COLOR_RED,
                        )
                    )

            # 7. Opryski i nawożenie dolistne (zmień zakres np. na 5..9 pod sam warzywnik)
            if 3 <= today.month <= 10 and today_row:
                t_max_today = float(today_row[2]) if today_row[2] is not None else None
                precip_today = float(today_row[3]) if today_row[3] is not None else 99.0
                wind_avg_today = float(today_row[5]) if today_row[5] is not None else None
                precip_tomorrow = (
                    float(tomorrow_row[3])
                    if tomorrow_row and tomorrow_row[3] is not None
                    else 0.0
                )
                if (
                    wind_avg_today is not None
                    and wind_avg_today < 14.4
                    and t_max_today is not None
                    and 10.0 <= t_max_today <= 25.0
                    and precip_today < 0.5
                    and precip_tomorrow < 2.0
                    and can_send_alert(cur, "spray_window", cooldown_days=5)
                ):
                    sent_alert_keys.append("spray_window")
                    if wind_avg_today <= 5.4:
                        wind_note = f"Optymalne warunki (śr. 6–20: **{wind_avg_today:.1f} km/h**)."
                    else:
                        wind_note = (
                            f"Akceptowalne warunki (śr. 6–20: **{wind_avg_today:.1f} km/h**, "
                            f"poniżej limitu 14,4 km/h)."
                        )
                    alert_embeds.append(
                        make_embed(
                            title="🧴 Dobre okno na opryski / nawożenie dolistne",
                            description=(
                                f"{wind_note}\n"
                                f"Bez deszczu i bez upału (max {t_max_today:.1f}°C)."
                            ),
                            color=COLOR_GREEN,
                        )
                    )
                elif (
                    wind_avg_today is not None
                    and wind_avg_today >= 14.4
                    and can_send_alert(cur, "spray_unfavorable", cooldown_days=3)
                ):
                    sent_alert_keys.append("spray_unfavorable")
                    if wind_avg_today <= 18.0:
                        detail = (
                            "Bez technik ograniczających znoszenie lepiej odłożyć oprysk "
                            "(z redukcją znoszenia ≥75% limit to 18 km/h)."
                        )
                    else:
                        detail = (
                            "Powyżej limitu 18 km/h — odłóż opryski, nawet przy użyciu "
                            "dyszy ograniczających znoszenie."
                        )
                    alert_embeds.append(
                        make_embed(
                            title="🚫 Niekorzystne warunki do oprysku",
                            description=(
                                f"Średni wiatr w dzień (6:00–20:00): **{wind_avg_today:.1f} km/h**\n"
                                f"{detail}"
                            ),
                            color=COLOR_ORANGE,
                        )
                    )

            # --- KANAŁ RAPORTÓW I PLANERA ---

            # 8a. Niedzielne podsumowanie zadań z Planera na nadchodzący tydzień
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
                    report_embeds.append(
                        make_embed(
                            title=f"📋 Planer na tydzień T{iso_week} ({iso_year})",
                            description="\n".join(lines),
                            color=COLOR_PURPLE,
                        )
                    )

            # 8b. Czwartkowe przypomnienie o zaległych zadaniach na bieżący tydzień
            if today.weekday() == 3:
                iso_year, iso_week, _ = today.isocalendar()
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
                open_tasks = cur.fetchall()
                if open_tasks:
                    lines = [f"• **{t}** — {a}" for t, a in open_tasks]
                    report_embeds.append(
                        make_embed(
                            title=f"⏰ Przed weekendem w T{iso_week} zostało jeszcze",
                            description="\n".join(lines),
                            color=COLOR_ORANGE,
                        )
                    )

            # Raport testowy przy ręcznym uruchomieniu z {"force_summary": true}
            if force_summary and today_row:
                w_date, t_min, t_max, precip, wind_g, wind_avg, soil_t, hum = today_row
                t_min_txt = f"{float(t_min):.1f}°C" if t_min is not None else "brak"
                t_max_txt = f"{float(t_max):.1f}°C" if t_max is not None else "brak"
                precip_txt = f"{float(precip):.1f} mm" if precip is not None else "brak"
                soil_txt = f"{float(soil_t):.1f}°C" if soil_t is not None else "brak"
                hum_txt = f"{float(hum):.0f}%" if hum is not None else "brak"
                gust_txt = f"{float(wind_g):.0f} km/h" if wind_g is not None else "brak"
                avg_txt = f"{float(wind_avg):.1f} km/h" if wind_avg is not None else "brak"
                report_embeds.append(
                    make_embed(
                        title=f"🌤️ Raport testowy GardenOS ({w_date.strftime('%d.%m.%Y')})",
                        description=None,
                        color=COLOR_TEAL,
                        fields=[
                            {"name": "Temperatura", "value": f"{t_min_txt} .. {t_max_txt}", "inline": True},
                            {"name": "Opady", "value": precip_txt, "inline": True},
                            {"name": "Wilgotność", "value": hum_txt, "inline": True},
                            {"name": "Wiatr śr. (6–20)", "value": avg_txt, "inline": True},
                            {"name": "Porywy max", "value": gust_txt, "inline": True},
                            {"name": "Gleba (6 cm)", "value": soil_txt, "inline": True},
                        ],
                    )
                )

            if not alert_embeds and not report_embeds:
                print("Brak alertów ani raportów do wysłania na Discorda.")
                return

            # Wysyłka na kanał alertów
            if alert_embeds:
                alert_greeting = (
                    f"**Dzie-nie-nie-UWAGA!!!** To ja, Midgu. Przekazuję pilne alerty na **{today.strftime('%d.%m.%Y')}**:"
                    if has_urgent
                    else f"**Dżeźdź.** To ja, Midgu. Przekazuję alerty ogrodowe na **{today.strftime('%d.%m.%Y')}**:"
                )
                send_embeds_to_discord(alert_webhook, alert_greeting, alert_embeds)
                print(f"Wysłano {len(alert_embeds)} kart(y) na kanał alertów.")

                if notified_alert_ids:
                    cur.execute(
                        """
                        UPDATE weather_alerts
                        SET notified_at = NOW()
                        WHERE alert_id = ANY(%s);
                        """,
                        (notified_alert_ids,),
                    )

                if sent_alert_keys:
                    cur.executemany(
                        """
                        INSERT INTO alert_history (alert_key, last_sent_at)
                        VALUES (%s, NOW())
                        ON CONFLICT (alert_key) DO UPDATE SET last_sent_at = NOW();
                        """,
                        [(k,) for k in sent_alert_keys],
                    )

                if notified_alert_ids or sent_alert_keys:
                    conn.commit()

            # Wysyłka na kanał raportów i Planera
            if report_embeds:
                if alert_embeds and reports_webhook == alert_webhook:
                    time.sleep(0.5)
                report_greeting = (
                    f"**Dżeźdź.** To ja, Starszy Kolega. Zapraszam na raport i Planer na **{today.strftime('%d.%m.%Y')}**:"
                )
                send_embeds_to_discord(reports_webhook, report_greeting, report_embeds)
                print(f"Wysłano {len(report_embeds)} kart(y) na kanał raportów.")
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