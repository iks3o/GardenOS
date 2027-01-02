import datetime
import decimal
import os
import json
import streamlit.components.v1 as components

import altair as alt
import pandas as pd
import plotly.graph_objects as go
import psycopg2
import streamlit as st
from dateutil.tz import gettz
from plotly.subplots import make_subplots
from psycopg2.extras import Json

WARSAW_TZ = gettz("Europe/Warsaw")

MONTH_NAMES = {
    1: "Styczeń", 2: "Luty", 3: "Marzec", 4: "Kwiecień",
    5: "Maj", 6: "Czerwiec", 7: "Lipiec", 8: "Sierpień",
    9: "Wrzesień", 10: "Październik", 11: "Listopad", 12: "Grudzień",
}
WEEKDAY_SHORT = {
    0: "Pon", 1: "Wt", 2: "Śr", 3: "Czw", 4: "Pt", 5: "Sob", 6: "Ndz",
}
UNITS = ["kg", "g", "szt", "pęczek"]
MOON_NAMES = [
    "Nów", "Sierp przybywający", "Pierwsza kwadra", "Rosnący garb",
    "Pełnia", "Znikający garb", "Ostatnia kwadra", "Znikający sierp",
]
MOON_EMOJIS = ["🌑", "🌒", "🌓", "🌔", "🌕", "🌖", "🌗", "🌘"]

WMO_CODES = {
    0: "☀️ Bezchmurnie",
    1: "🌤️ Przeważnie pogodnie",
    2: "⛅ Częściowe zachmurzenie",
    3: "☁️ Pochmurno",
    45: "🌫️ Mgła",
    48: "🌫️ Mgła osadzająca szadź",
    51: "🌦️ Słaba mżawka",
    53: "🌦️ Mżawka",
    55: "🌧️ Gęsta mżawka",
    56: "🌧️ Słaba marznąca mżawka",
    57: "🌧️ Marznąca mżawka",
    61: "🌦️ Słaby deszcz",
    63: "🌧️ Deszcz",
    65: "🌧️ Ulewny deszcz",
    66: "🌨️ Słaby marznący deszcz",
    67: "🌨️ Marznący deszcz",
    71: "🌨️ Słaby śnieg",
    73: "❄️ Śnieg",
    75: "❄️ Intensywny śnieg",
    77: "❄️ Ziarna śnieżne",
    80: "🌦️ Słabe przelotne opady",
    81: "🌧️ Przelotny deszcz",
    82: "⛈️ Silne przelotne opady",
    85: "🌨️ Przelotny śnieg",
    86: "❄️ Silne opady śniegu",
    95: "⛈️ Burza",
    96: "⛈️ Burza z drobnym gradem",
    99: "⛈️ Burza z gradem",
}

SEASON_LABELS = {
    "przedplon": "Przedplon (wiosna)",
    "glowny": "Plon główny (lato)",
    "poplon": "Poplon (jesień)",
}
TERRAIN_LABELS = {
    "poletko": "Poletko",
    "foliowka": "Foliówka",
    "grzadka": "Podwyższona grządka",
    "sciezka": "Ścieżka",
    "trawnik": "Trawnik",
    "kompost": "Kompostownik",
    "woda": "Woda / beczka",
}
PLANT_PALETTE = [
    "#e76f51", "#f4a261", "#e9c46a", "#8ab17d", "#5dbb76", "#2a9d8f",
    "#4ea8de", "#72efdd", "#a29bfe", "#f28482", "#f6bd60", "#b5e48c",
    "#c77dff", "#ff9f1c", "#ffbf69", "#80ed99", "#90dbf4", "#ff8fab",
]

_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
garden_grid = components.declare_component(
    "garden_grid",
    path=os.path.join(_BASE_DIR, "components", "garden_grid"),
)

def get_conn():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "db"),
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.getenv("POSTGRES_DB", "gardenos"),
        user=os.getenv("POSTGRES_USER", "gardenos"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )


def fetch_df(query: str, params=None) -> pd.DataFrame:
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(query, params)
            rows = cur.fetchall()
            cols = [desc[0] for desc in cur.description]
        return pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()


def execute_sql(query: str, params=None):
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(query, params)
    finally:
        conn.close()


def upsert_price(year: int, plant_id: int, market_price: float, unit: str) -> str:
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id FROM prices WHERE year = %s AND plant_id = %s;",
                    (year, plant_id),
                )
                row = cur.fetchone()
                if row:
                    cur.execute(
                        "UPDATE prices SET market_price = %s, unit = %s WHERE id = %s;",
                        (market_price, unit, row[0]),
                    )
                    return "updated"
                cur.execute(
                    """
                    INSERT INTO prices (year, plant_id, market_price, unit)
                    VALUES (%s, %s, %s, %s);
                    """,
                    (year, plant_id, market_price, unit),
                )
                return "inserted"
    finally:
        conn.close()


def toggle_task(task_id: int):
    new_state = st.session_state[f"task_{task_id}"]
    execute_sql(
        """
        UPDATE planner_tasks
        SET is_done = %s,
            done_at = CASE WHEN %s THEN NOW() ELSE NULL END
        WHERE id = %s;
        """,
        (new_state, new_state, task_id),
    )


def moon_phase(day: datetime.date) -> tuple[str, str]:
    synodic = 29.530589
    age = (day - datetime.date(2000, 1, 6)).days % synodic
    idx = int(
        decimal.Decimal(str((age / synodic) * 8)).quantize(
            decimal.Decimal("1"), rounding=decimal.ROUND_HALF_UP
        )
    ) % 8
    return MOON_EMOJIS[idx], MOON_NAMES[idx]


def fmt_pln(val) -> str:
    return f"{float(val):.2f} zł".replace(".", ",")


def fmt_pct(val) -> str:
    if val is None or pd.isna(val):
        return "brak kosztów"
    return f"{float(val):.1f}%".replace(".", ",")


def fmt_roi_delta(val) -> tuple[str, str]:
    if val is None or pd.isna(val):
        return "brak kosztów", "off"
    return f"{float(val):+.1f}% ROI".replace(".", ","), "normal"


def fmt_num(val, suffix: str = "", digits: int = 1) -> str:
    if val is None or pd.isna(val):
        return "brak"
    return f"{float(val):.{digits}f}{suffix}".replace(".", ",")


def format_dt_warsaw(val) -> str:
    if val is None or pd.isna(val):
        return "brak danych"
    if isinstance(val, pd.Timestamp):
        val = val.to_pydatetime()
    if val.tzinfo is not None:
        val = val.astimezone(WARSAW_TZ)
    return val.strftime("%d.%m.%Y %H:%M")


def wmo_label(code) -> str:
    if code is None or pd.isna(code):
        return "—"
    c = int(code)
    return WMO_CODES.get(c, f"Kod {c}")


def evaluate_spray_window(
    today_row, tomorrow_row, today_date: datetime.date
) -> tuple[str, str]:
    """Zwraca (poziom_st, opis) zgodny z progami w DAG-u Airflowa."""
    if today_row is None:
        return "info", "🧴 Oprysk dziś: brak danych pogodowych na dzisiaj."

    t_max = float(today_row["temp_max"]) if pd.notna(today_row["temp_max"]) else None
    precip_today = (
        float(today_row["precipitation_mm"])
        if pd.notna(today_row["precipitation_mm"])
        else None
    )
    wind_avg = (
        float(today_row["wind_speed_mean_kmh"])
        if pd.notna(today_row["wind_speed_mean_kmh"])
        else None
    )
    precip_tom = (
        float(tomorrow_row["precipitation_mm"])
        if tomorrow_row is not None and pd.notna(tomorrow_row["precipitation_mm"])
        else 0.0
    )

    if wind_avg is None or t_max is None or precip_today is None:
        return (
            "info",
            "🧴 Oprysk dziś: brak pełnych danych (wiatr dzienny / temp. / opady).",
        )

    season_note = (
        " *(poza głównym sezonem)*" if today_date.month in (11, 12, 1, 2, 3) else ""
    )

    errors = []
    warnings = []

    if precip_today >= 0.5:
        errors.append(f"opady dziś ({fmt_num(precip_today, ' mm')})")
    if precip_tom >= 2.0:
        errors.append(f"opady jutro ({fmt_num(precip_tom, ' mm')})")

    if wind_avg > 18.0:
        errors.append(
            f"wiatr śr. 6–20: {fmt_num(wind_avg, ' km/h')} (powyżej limitu 18 km/h)"
        )
    elif wind_avg >= 14.4:
        warnings.append(
            f"wiatr śr. 6–20: {fmt_num(wind_avg, ' km/h')} "
            f"(powyżej 14,4 km/h — tylko technika redukująca znoszenie ≥75%)"
        )

    if t_max < 10.0:
        warnings.append(f"za chłodno (max {fmt_num(t_max, '°C')}, zalecane ≥10°C)")
    elif t_max > 25.0:
        warnings.append(f"za gorąco (max {fmt_num(t_max, '°C')}, zalecane ≤25°C)")

    if errors:
        reasons = "; ".join(errors + warnings)
        return "error", f"🚫 **Oprysk dziś: niekorzystne warunki** — {reasons}.{season_note}"

    if warnings:
        reasons = "; ".join(warnings)
        return "warning", f"⚠️ **Oprysk dziś: ostrożnie / wstrzymaj się** — {reasons}.{season_note}"

    if wind_avg <= 5.4:
        if wind_avg < 1.8:
            wind_desc = f"bardzo słaby wiatr (śr. 6–20: {fmt_num(wind_avg, ' km/h')})"
        else:
            wind_desc = f"optymalny wiatr wg IOR-PIB (śr. 6–20: {fmt_num(wind_avg, ' km/h')})"
    else:
        wind_desc = (
            f"akceptowalny wiatr (śr. 6–20: {fmt_num(wind_avg, ' km/h')}, "
            f"poniżej 14,4 km/h)"
        )

    return (
        "success",
        f"🧴 **Oprysk dziś: dobre okno** — {wind_desc}, bez deszczu, "
        f"max {fmt_num(t_max, '°C')}.{season_note}",
    )


def render_spray_banner(level: str, text: str):
    if level == "success":
        st.success(text)
    elif level == "warning":
        st.warning(text)
    elif level == "error":
        st.error(text)
    else:
        st.info(text)


def render_active_alerts(alerts_df: pd.DataFrame):
    if alerts_df.empty:
        return
    for row in alerts_df.itertuples():
        sev = int(row.severity) if pd.notna(row.severity) else None
        sev_txt = f"st. {sev}" if sev is not None else "brak st."
        valid_to_txt = format_dt_warsaw(row.valid_to)
        prob_txt = (
            f" | Prawdop.: {int(row.probability)}%"
            if pd.notna(row.probability)
            else ""
        )
        desc = (row.description or "").strip()
        msg = (
            f"**⚠️ IMGW ({sev_txt}) — {row.event_name}**  \n"
            f"Ważne do: **{valid_to_txt}**{prob_txt}"
            + (f"  \n{desc}" if desc else "")
        )
        if sev is not None and sev >= 2:
            st.error(msg)
        else:
            st.warning(msg)


def add_today_line(fig: go.Figure, today_date: datetime.date, dates_series: pd.Series):
    if dates_series.empty:
        return
    min_d = dates_series.min().date()
    max_d = dates_series.max().date()
    if min_d <= today_date <= max_d:
        iso = today_date.isoformat()
        fig.add_shape(
            type="line",
            x0=iso,
            x1=iso,
            y0=0,
            y1=1,
            xref="x",
            yref="paper",
            line=dict(color="rgba(120, 120, 120, 0.7)", width=1.5, dash="dash"),
        )
        fig.add_annotation(
            x=iso,
            y=1,
            xref="x",
            yref="paper",
            text="Dziś",
            showarrow=False,
            yshift=10,
            font=dict(size=11, color="rgba(120, 120, 120, 0.95)"),
        )


def next_soil_milestone(avg_soil) -> str:
    if avg_soil is None or pd.isna(avg_soil):
        return "brak danych"
    val = float(avg_soil)
    if val < 5.0:
        return "próg 5°C: przedplon"
    if val < 10.0:
        return "≥5°C (przedplon OK), kolejny: 10°C"
    if val < 15.0:
        return "≥10°C (buraki/fasolka OK), kolejny: 15°C"
    return "≥15°C (ciepłolubne OK)"

def _as_dict(val) -> dict:
    if not val:
        return {}
    if isinstance(val, str):
        return json.loads(val)
    return dict(val)


def build_plants_meta(df: pd.DataFrame) -> list[dict]:
    species_counts = df["species"].str.lower().value_counts().to_dict()
    items = []
    for idx, row in enumerate(df.itertuples()):
        sp = str(row.species).strip()
        vr = str(row.variety).strip()
        if species_counts.get(sp.lower(), 0) > 1 and vr:
            code = (sp[:1] + vr[:1]).upper()
        else:
            code = sp[:2].upper()
        items.append(
            {
                "id": int(row.id),
                "label": f"{sp} {vr}",
                "code": code,
                "color": PLANT_PALETTE[idx % len(PLANT_PALETTE)],
            }
        )
    return items


def load_garden_layout(year: int, season: str) -> tuple[int, int, dict, dict, bool]:
    base_df = fetch_df(
        "SELECT width_tiles, height_tiles, terrain_json FROM garden_base WHERE year = %s;",
        (year,),
    )
    inherited = False
    if not base_df.empty:
        w = int(base_df.iloc[0]["width_tiles"])
        h = int(base_df.iloc[0]["height_tiles"])
        terrain = _as_dict(base_df.iloc[0]["terrain_json"])
    else:
        prev_df = fetch_df(
            """
            SELECT width_tiles, height_tiles, terrain_json
            FROM garden_base
            ORDER BY year DESC
            LIMIT 1;
            """
        )
        if not prev_df.empty:
            w = int(prev_df.iloc[0]["width_tiles"])
            h = int(prev_df.iloc[0]["height_tiles"])
            terrain = _as_dict(prev_df.iloc[0]["terrain_json"])
            inherited = True
        else:
            w, h, terrain = 110, 110, {}

    pl_df = fetch_df(
        "SELECT plants_json FROM garden_plantings WHERE year = %s AND season = %s;",
        (year, season),
    )
    plants = _as_dict(pl_df.iloc[0]["plants_json"]) if not pl_df.empty else {}
    return w, h, terrain, plants, inherited


def save_garden_layout(
    year: int, season: str, w: int, h: int, terrain: dict, plants: dict
):
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO garden_base (year, width_tiles, height_tiles, terrain_json, updated_at)
                    VALUES (%s, %s, %s, %s, NOW())
                    ON CONFLICT (year) DO UPDATE SET
                        width_tiles = EXCLUDED.width_tiles,
                        height_tiles = EXCLUDED.height_tiles,
                        terrain_json = EXCLUDED.terrain_json,
                        updated_at = NOW();
                    """,
                    (year, w, h, Json(terrain)),
                )
                cur.execute(
                    """
                    INSERT INTO garden_plantings (year, season, plants_json, updated_at)
                    VALUES (%s, %s, %s, NOW())
                    ON CONFLICT (year, season) DO UPDATE SET
                        plants_json = EXCLUDED.plants_json,
                        updated_at = NOW();
                    """,
                    (year, season, Json(plants)),
                )
    finally:
        conn.close()


def make_starter_terrain(w: int = 110, h: int = 110) -> dict:
    """Poletko 2×5 m + ścieżka 1×5 m + foliówka 2×5 m na środku siatki."""
    terrain = {}
    x0 = max(0, (w - 50) // 2)
    y0 = max(0, (h - 50) // 2)
    for y in range(y0, min(h, y0 + 50)):
        for x in range(x0, min(w, x0 + 20)):
            terrain[f"{x},{y}"] = "poletko"
        for x in range(x0 + 20, min(w, x0 + 30)):
            terrain[f"{x},{y}"] = "sciezka"
        for x in range(x0 + 30, min(w, x0 + 50)):
            terrain[f"{x},{y}"] = "foliowka"
    return terrain

st.set_page_config(page_title="GardenOS", page_icon="🌱", layout="centered")
st.title("🌱 GardenOS")

today = datetime.datetime.now(WARSAW_TZ).date()
tomorrow = today + datetime.timedelta(days=1)

plants_df = fetch_df(
    "SELECT id, species, variety, default_unit FROM plants ORDER BY species, variety;"
)
plant_options = {
    f"{row.species} {row.variety}": (int(row.id), row.default_unit)
    for row in plants_df.itertuples()
}

# Wspólne dane pogodowe (jeden zestaw zapytań dla Dashboardu i zakładki Pogoda)
active_alerts_df = fetch_df(
    """
    SELECT alert_id, event_name, severity, probability, valid_from, valid_to, description
    FROM weather_alerts
    WHERE valid_to IS NULL OR valid_to >= NOW()
    ORDER BY severity DESC NULLS LAST, valid_from;
    """
)

today_tomorrow_df = fetch_df(
    """
    SELECT weather_date, temp_min, temp_max, precipitation_mm, et0_mm,
           water_balance_mm, wind_gusts_max_kmh, wind_speed_mean_kmh,
           soil_temp_6cm_mean, soil_moisture_3_9cm_mean, humidity_mean,
           weather_code, fetched_at
    FROM weather_daily
    WHERE weather_date IN (%s, %s)
    ORDER BY weather_date;
    """,
    (today, tomorrow),
)

d3 = today - datetime.timedelta(days=3)
d2 = today - datetime.timedelta(days=2)
d1 = today - datetime.timedelta(days=1)

stats_3d_row = fetch_df(
    """
    SELECT
        COALESCE(SUM(water_balance_mm) FILTER (WHERE weather_date BETWEEN %s AND %s), 0) AS bal_3d,
        COUNT(water_balance_mm) FILTER (WHERE weather_date BETWEEN %s AND %s) AS bal_days,
        AVG(soil_temp_6cm_mean) FILTER (WHERE weather_date BETWEEN %s AND %s) AS avg_soil_3d,
        COUNT(soil_temp_6cm_mean) FILTER (WHERE weather_date BETWEEN %s AND %s) AS soil_days,
        COUNT(*) FILTER (
            WHERE weather_date BETWEEN %s AND %s
              AND humidity_mean >= 80
              AND precipitation_mm >= 1.0
              AND temp_max BETWEEN 15 AND 28
              AND temp_min >= 10
        ) AS fungal_days
    FROM weather_daily
    WHERE weather_date BETWEEN %s AND %s;
    """,
    (d3, d1, d3, d1, d2, today, d2, today, d3, d1, d3, today),
).iloc[0]

today_row = None
tomorrow_row = None
if not today_tomorrow_df.empty:
    t_match = today_tomorrow_df[today_tomorrow_df["weather_date"] == today]
    tm_match = today_tomorrow_df[today_tomorrow_df["weather_date"] == tomorrow]
    if not t_match.empty:
        today_row = t_match.iloc[0]
    if not tm_match.empty:
        tomorrow_row = tm_match.iloc[0]

spray_level, spray_text = evaluate_spray_window(today_row, tomorrow_row, today)

tab_dashboard, tab_pogoda, tab_mapa, tab_planer, tab_zbiory, tab_koszty, tab_cennik = st.tabs(
    ["📊 Dashboard", "🌤️ Pogoda", "🗺️ Mapa ogrodu", "✅ Planer", "🧺 Zbiory", "💸 Koszty", "🏷️ Cennik"]
)

# ---------- TAB 1: DASHBOARD ----------
with tab_dashboard:
    render_active_alerts(active_alerts_df)

    iso_week = today.isocalendar()[1]
    m_emoji, m_name = moon_phase(today)

    h1, h2, h3 = st.columns([1, 1, 1.8])
    h1.metric("Dzisiaj", today.strftime("%d.%m.%Y"))
    h2.metric("Tydzień roku", f"T{iso_week}")
    h3.metric("Księżyc", f"{m_emoji} {m_name}")

    # Pasek pogodowy na Dashboardzie
    if today_row is not None:
        temp_txt = (
            f"{fmt_num(today_row['temp_min'], '°')} / {fmt_num(today_row['temp_max'], '°C')}"
            if pd.notna(today_row["temp_min"]) and pd.notna(today_row["temp_max"])
            else "brak"
        )
        soil_txt = fmt_num(today_row["soil_temp_6cm_mean"], "°C")
        bal_3d_txt = (
            fmt_num(stats_3d_row["bal_3d"], " mm")
            if int(stats_3d_row["bal_days"]) > 0
            else "brak"
        )
        bal_help = (
            "Suma bilansu wodnego (opady − ET0) z ostatnich 3 dni. "
            "Próg podlewania: -6 mm (marzec/październik) i -10 mm (kwiecień–wrzesień)."
        )
        w1, w2, w3 = st.columns(3)
        w1.metric(
            "Temp. dziś (min / max)",
            temp_txt,
            help=f"{wmo_label(today_row['weather_code'])} | Opady: {fmt_num(today_row['precipitation_mm'], ' mm')}",
        )
        w2.metric("Gleba (6 cm)", soil_txt)
        w3.metric("Bilans wody (3 dni)", bal_3d_txt, help=bal_help)
        render_spray_banner(spray_level, spray_text)
    else:
        st.info("Brak danych pogodowych na dzisiaj — sprawdź DAG `gardenos_weather_and_alerts`.")

    st.divider()

    dash_years_df = fetch_df(
        """
        SELECT DISTINCT year FROM (
            SELECT year FROM harvests
            UNION SELECT year FROM costs
            UNION SELECT year FROM planner_tasks
        ) y
        ORDER BY year DESC;
        """
    )
    dash_years = (
        [int(y) for y in dash_years_df["year"].tolist()]
        if not dash_years_df.empty
        else [today.year]
    )
    default_year_idx = dash_years.index(2026) if 2026 in dash_years else 0
    dash_year = st.selectbox(
        "Sezon (rok)", dash_years, index=default_year_idx, key="dash_year"
    )

    garden_df = fetch_df(
        "SELECT * FROM v_garden_summary WHERE year = %s;", (dash_year,)
    )

    if garden_df.empty:
        st.info(f"Brak zbiorów i kosztów dla roku {dash_year}.")
    else:
        g = garden_df.iloc[0]
        if int(g["missing_price_rows"]) > 0 or int(g["unit_mismatch_rows"]) > 0:
            st.warning(
                f"Uwaga na dane ({dash_year}): "
                f"{int(g['missing_price_rows'])} zbiorów bez ceny w cenniku, "
                f"{int(g['unit_mismatch_rows'])} z niezgodną jednostką."
            )

        st.subheader("Rentowność ogrodu")
        m1, m2 = st.columns(2)
        m1.metric("Wartość zbiorów", fmt_pln(g["revenue"]))
        m2.metric(
            "Wydano łącznie",
            fmt_pln(g["total_cost"]),
            help=f"Rośliny: {fmt_pln(g['plant_cost'])} | Infrastruktura: {fmt_pln(g['infra_cost'])}",
        )

        roi_tot_txt, roi_tot_color = fmt_roi_delta(g["roi_total_pct"])
        roi_op_txt, roi_op_color = fmt_roi_delta(g["roi_operational_pct"])

        p1, p2 = st.columns(2)
        p1.metric(
            "Zysk całkowity",
            fmt_pln(g["total_profit"]),
            delta=roi_tot_txt,
            delta_color=roi_tot_color,
        )
        p2.metric(
            "Zysk operacyjny",
            fmt_pln(g["operational_profit"]),
            delta=roi_op_txt,
            delta_color=roi_op_color,
            help="Bez kosztów infrastruktury (np. kurier).",
        )

        if g["roi_total_pct"] is not None and not pd.isna(g["roi_total_pct"]):
            bar_val = max(0.0, min(1.0, float(g["roi_total_pct"]) / 100.0))
            st.caption("Postęp ROI całkowitego (skala 0–100%)")
            st.progress(bar_val)

        # --- TOP 5 roślin ---
        st.subheader("TOP 5 roślin (zysk)")
        plant_sum_df = fetch_df(
            """
            SELECT species, variety, total_qty, unit, market_price, price_unit,
                   garden_unit_cost, revenue, cost, profit, roi_pct
            FROM v_plant_summary
            WHERE year = %s
            ORDER BY profit DESC;
            """,
            (dash_year,),
        )

        if not plant_sum_df.empty:
            top5 = plant_sum_df.head(5).copy()
            top5["Roślina"] = top5["species"] + " " + top5["variety"]
            top5["Zysk (zł)"] = top5["profit"].astype(float)
            chart = (
                alt.Chart(top5)
                .mark_bar(color="#4CAF50")
                .encode(
                    x=alt.X("Zysk (zł):Q", title="Zysk (zł)"),
                    y=alt.Y("Roślina:N", sort="-x", title=None),
                    tooltip=["Roślina", alt.Tooltip("Zysk (zł):Q", format=".2f")],
                )
                .properties(height=220)
            )
            st.altair_chart(chart, use_container_width=True)

            # --- Karta pojedynczej rośliny ---
            st.subheader("Zysk na wybranej roślinie")
            plant_sum_df["label"] = (
                plant_sum_df["species"] + " " + plant_sum_df["variety"]
            )
            chosen_dash_plant = st.selectbox(
                "Wybierz roślinę",
                plant_sum_df["label"].tolist(),
                key="dash_plant",
            )
            row_p = plant_sum_df[plant_sum_df["label"] == chosen_dash_plant].iloc[0]

            c1, c2, c3 = st.columns(3)
            c1.metric("Zysk", fmt_pln(row_p["profit"]))
            c2.metric("ROI", fmt_pct(row_p["roi_pct"]))
            qty_txt = (
                f"{float(row_p['total_qty']):g} {row_p['unit']}"
                if row_p["total_qty"] is not None
                and not pd.isna(row_p["total_qty"])
                and float(row_p["total_qty"]) > 0
                else "0"
            )
            c3.metric("Plon", qty_txt)

            r1, r2 = st.columns(2)
            mkt_txt = (
                f"{fmt_pln(row_p['market_price'])} / {row_p['price_unit']}"
                if row_p["market_price"] is not None and not pd.isna(row_p["market_price"])
                else "brak ceny"
            )
            grd_txt = (
                f"{fmt_pln(row_p['garden_unit_cost'])} / {row_p['price_unit']}"
                if row_p["garden_unit_cost"] is not None and not pd.isna(row_p["garden_unit_cost"])
                else "brak plonu"
            )
            r1.metric("Cena rynkowa", mkt_txt)
            r2.metric("Koszt z ogrodu", grd_txt)

    # --- Szybki status zadań ---
    st.divider()
    st.subheader(f"Zadania ({dash_year})")
    tasks_stat = fetch_df(
        """
        SELECT
            COUNT(*) FILTER (WHERE NOT is_done) AS todo,
            COUNT(*) FILTER (WHERE is_done) AS done
        FROM planner_tasks
        WHERE year = %s;
        """,
        (dash_year,),
    ).iloc[0]
    t1, t2 = st.columns(2)
    t1.metric("Do zrobienia", int(tasks_stat["todo"]))
    t2.metric("Zrobione", int(tasks_stat["done"]))

# ---------- TAB 2: POGODA ----------
with tab_pogoda:
    render_active_alerts(active_alerts_df)
    render_spray_banner(spray_level, spray_text)

    # Podsumowanie 3-dniowych wskaźników ogrodniczych
    s1, s2, s3 = st.columns(3)
    soil_3d_val = stats_3d_row["avg_soil_3d"]
    s1.metric(
        "Gleba śr. (3 dni, 6 cm)",
        fmt_num(soil_3d_val, "°C"),
        help=f"Liczba dni z pomiarem: {int(stats_3d_row['soil_days'])}/3.",
    )
    st.caption(f"🌱 Status siewu: **{next_soil_milestone(soil_3d_val)}**")
    s2.metric(
        "Bilans wody (3 dni)",
        fmt_num(stats_3d_row["bal_3d"], " mm")
        if int(stats_3d_row["bal_days"]) > 0
        else "brak",
        help="Marzec/październik: alert poniżej -6 mm | kwiecień–wrzesień: poniżej -10 mm.",
    )
    fungal_days = int(stats_3d_row["fungal_days"])
    fungal_label = (
        f"{fungal_days}/3 dni"
        if 6 <= today.month <= 9
        else f"{fungal_days}/3 (uśpione)"
    )
    s3.metric(
        "Ryzyko grzybowe (3 dni)",
        fungal_label,
        help="Dni z wilgotnością ≥80%, opadem ≥1 mm, temp. max 15–28°C i min ≥10°C (alert od 2/3 dni, czerwiec–wrzesień).",
    )

    st.divider()

    range_options = {
        "Ostatnie 7 dni + prognoza": 7,
        "Ostatnie 14 dni + prognoza": 14,
        "Ostatnie 30 dni + prognoza": 30,
        "Wszystkie dane": None,
    }
    selected_range = st.radio(
        "Zakres wykresów i tabeli",
        list(range_options.keys()),
        index=1,
        horizontal=True,
        key="weather_range",
    )
    days_back = range_options[selected_range]

    if days_back is not None:
        w_df = fetch_df(
            """
            SELECT weather_date, temp_min, temp_max, precipitation_mm, et0_mm,
                   water_balance_mm, wind_gusts_max_kmh, wind_speed_mean_kmh,
                   soil_temp_6cm_mean, soil_moisture_3_9cm_mean, humidity_mean,
                   weather_code, is_forecast, fetched_at
            FROM weather_daily
            WHERE weather_date >= %s
            ORDER BY weather_date ASC;
            """,
            (today - datetime.timedelta(days=days_back),),
        )
    else:
        w_df = fetch_df(
            """
            SELECT weather_date, temp_min, temp_max, precipitation_mm, et0_mm,
                   water_balance_mm, wind_gusts_max_kmh, wind_speed_mean_kmh,
                   soil_temp_6cm_mean, soil_moisture_3_9cm_mean, humidity_mean,
                   weather_code, is_forecast, fetched_at
            FROM weather_daily
            ORDER BY weather_date ASC;
            """
        )

    if w_df.empty:
        st.info("Tabela `weather_daily` jest jeszcze pusta — uruchom DAG `gardenos_weather_and_alerts`.")
    else:
        numeric_cols = [
            "temp_min", "temp_max", "precipitation_mm", "et0_mm",
            "water_balance_mm", "wind_gusts_max_kmh", "wind_speed_mean_kmh",
            "soil_temp_6cm_mean", "soil_moisture_3_9cm_mean", "humidity_mean",
        ]
        for col in numeric_cols:
            w_df[col] = pd.to_numeric(w_df[col], errors="coerce")

        w_df["date_dt"] = pd.to_datetime(w_df["weather_date"])
        w_df["bal_3d_mm"] = (
            w_df["water_balance_mm"].rolling(window=3, min_periods=1).sum()
        )

        # --- Wykres 1: Temperatura powietrza i gleby ---
        st.subheader("🌡️ Temperatura powietrza i gleby (6 cm)")
        fig_temp = go.Figure()
        fig_temp.add_trace(
            go.Scatter(
                x=w_df["date_dt"],
                y=w_df["temp_min"],
                mode="lines+markers",
                name="Temp. min (°C)",
                line=dict(color="#2980B9", width=2),
                marker=dict(size=5),
                hovertemplate="%{y:.1f}°C<extra>Min</extra>",
            )
        )
        fig_temp.add_trace(
            go.Scatter(
                x=w_df["date_dt"],
                y=w_df["temp_max"],
                mode="lines+markers",
                name="Temp. max (°C)",
                line=dict(color="#E67E22", width=2),
                marker=dict(size=5),
                fill="tonexty",
                fillcolor="rgba(230, 126, 34, 0.16)",
                hovertemplate="%{y:.1f}°C<extra>Max</extra>",
            )
        )
        fig_temp.add_trace(
            go.Scatter(
                x=w_df["date_dt"],
                y=w_df["soil_temp_6cm_mean"],
                mode="lines+markers",
                name="Gleba 6 cm (°C)",
                line=dict(color="#2ECC71", width=2.8),
                marker=dict(size=5),
                hovertemplate="%{y:.1f}°C<extra>Gleba 6 cm</extra>",
            )
        )

        # Linie progowe temperatury gleby do siewu i 0°C
        fig_temp.add_hline(
            y=0,
            line_dash="dot",
            line_color="rgba(52, 152, 219, 0.6)",
            annotation_text="0°C",
            annotation_position="bottom right",
        )
        for thresh, lbl, col in [
            (5, "5°C przedplon", "rgba(46, 204, 113, 0.65)"),
            (10, "10°C buraki/fasolka", "rgba(241, 196, 15, 0.75)"),
            (15, "15°C ciepłolubne", "rgba(231, 76, 60, 0.65)"),
        ]:
            fig_temp.add_hline(
                y=thresh,
                line_dash="dash",
                line_color=col,
                line_width=1,
                annotation_text=lbl,
                annotation_position="top right",
                annotation_font_size=10,
            )

        add_today_line(fig_temp, today, w_df["date_dt"])
        fig_temp.update_layout(
            height=360,
            hovermode="x unified",
            margin=dict(l=10, r=15, t=55, b=10),
            yaxis_title="°C",
            legend=dict(orientation="h", yanchor="bottom", y=1.06, xanchor="left", x=0),
        )
        st.plotly_chart(fig_temp, use_container_width=True)

        # --- Wykres 2: Opady, parowanie ET0 i bilans 3-dniowy ---
        st.subheader("💧 Opady, parowanie (ET0) i bilans 3-dniowy")
        fig_water = make_subplots(specs=[[{"secondary_y": True}]])
        fig_water.add_trace(
            go.Bar(
                x=w_df["date_dt"],
                y=w_df["precipitation_mm"],
                name="Opady (mm)",
                marker_color="#3498DB",
                hovertemplate="%{y:.1f} mm<extra>Opady</extra>",
            ),
            secondary_y=False,
        )
        fig_water.add_trace(
            go.Bar(
                x=w_df["date_dt"],
                y=w_df["et0_mm"],
                name="Parowanie ET0 (mm)",
                marker_color="#F39C12",
                opacity=0.8,
                hovertemplate="%{y:.1f} mm<extra>ET0</extra>",
            ),
            secondary_y=False,
        )
        fig_water.add_trace(
            go.Scatter(
                x=w_df["date_dt"],
                y=w_df["bal_3d_mm"],
                mode="lines+markers",
                name="Bilans 3 dni (mm)",
                line=dict(color="#1ABC9C", width=2.5),
                marker=dict(size=5),
                hovertemplate="%{y:.1f} mm<extra>Bilans 3 dni</extra>",
            ),
            secondary_y=True,
        )
        fig_water.add_hline(
            y=0,
            line_dash="dot",
            line_color="rgba(150, 150, 150, 0.5)",
            secondary_y=True,
        )
        min_bal = w_df["bal_3d_mm"].min(skipna=True)
        if 3 <= today.month <= 10 or (pd.notna(min_bal) and min_bal < 0):
            thresh = -6.0 if today.month in (3, 10) else -10.0
            fig_water.add_hline(
                y=thresh,
                line_dash="dash",
                line_color="#E74C3C",
                line_width=1.2,
                annotation_text=f"Próg podlewania ({thresh:.0f} mm)",
                annotation_position="bottom left",
                annotation_font_size=10,
                secondary_y=True,
            )
        add_today_line(fig_water, today, w_df["date_dt"])
        fig_water.update_layout(
            barmode="group",
            height=350,
            hovermode="x unified",
            margin=dict(l=10, r=15, t=55, b=10),
            legend=dict(orientation="h", yanchor="bottom", y=1.06, xanchor="left", x=0),
        )
        fig_water.update_yaxes(title_text="mm / dzień", secondary_y=False)
        fig_water.update_yaxes(title_text="Bilans 3 dni (mm)", secondary_y=True)
        st.plotly_chart(fig_water, use_container_width=True)

        # --- Wykres 3: Wiatr dzienny i porywy ---
        st.subheader("💨 Wiatr dzienny (6:00–20:00) i porywy")
        show_storm_lines = st.checkbox(
            "Pokaż progi silnego wiatru i wichury (70 / 90 km/h)",
            value=False,
            key="show_storm_lines",
        )
        fig_wind = go.Figure()
        fig_wind.add_trace(
            go.Bar(
                x=w_df["date_dt"],
                y=w_df["wind_gusts_max_kmh"],
                name="Porywy max (km/h)",
                marker_color="rgba(155, 89, 182, 0.55)",
                hovertemplate="%{y:.0f} km/h<extra>Porywy max</extra>",
            )
        )
        fig_wind.add_trace(
            go.Scatter(
                x=w_df["date_dt"],
                y=w_df["wind_speed_mean_kmh"],
                mode="lines+markers",
                name="Wiatr śr. 6–20 (km/h)",
                line=dict(color="#1F618D", width=2.5),
                marker=dict(size=6),
                hovertemplate="%{y:.1f} km/h<extra>Śr. 6–20</extra>",
            )
        )

        gust_max_val = w_df["wind_gusts_max_kmh"].max(skipna=True)
        avg_max_val = w_df["wind_speed_mean_kmh"].max(skipna=True)
        peak_wind = max(
            float(gust_max_val) if pd.notna(gust_max_val) else 0.0,
            float(avg_max_val) if pd.notna(avg_max_val) else 0.0,
        )

        wind_thresholds = [
            (14.4, "14,4 limit oprysku", "#2ECC71"),
            (18.0, "18 antyznoszenie", "#F39C12"),
            (50.0, "50 zabezpiecz ogród", "#E67E22"),
        ]
        if show_storm_lines or peak_wind >= 55.0:
            wind_thresholds.append((70.0, "70 IMGW st. 1", "#E74C3C"))
        if show_storm_lines or peak_wind >= 75.0:
            wind_thresholds.append((90.0, "90 wichura", "#922B21"))

        for w_val, w_lbl, w_col in wind_thresholds:
            fig_wind.add_hline(
                y=w_val,
                line_dash="dash",
                line_color=w_col,
                line_width=1.2,
                annotation_text=w_lbl,
                annotation_position="top left",
                annotation_font_size=10,
            )

        add_today_line(fig_wind, today, w_df["date_dt"])
        fig_wind.update_layout(
            height=350,
            hovermode="x unified",
            margin=dict(l=10, r=15, t=55, b=10),
            yaxis_title="km/h",
            legend=dict(orientation="h", yanchor="bottom", y=1.06, xanchor="left", x=0),
        )
        st.plotly_chart(fig_wind, use_container_width=True)

        # --- Wykres 4: Wilgotność powietrza i gleby ---
        st.subheader("🍄 Wilgotność powietrza i gleby (3–9 cm)")
        fig_hum = make_subplots(specs=[[{"secondary_y": True}]])
        fig_hum.add_trace(
            go.Scatter(
                x=w_df["date_dt"],
                y=w_df["humidity_mean"],
                mode="lines+markers",
                name="Wilgotność pow. (%)",
                line=dict(color="#5DADE2", width=2.4),
                marker=dict(size=5),
                hovertemplate="%{y:.0f}%<extra>Powietrze</extra>",
            ),
            secondary_y=False,
        )
        fig_hum.add_trace(
            go.Scatter(
                x=w_df["date_dt"],
                y=w_df["soil_moisture_3_9cm_mean"],
                mode="lines+markers",
                name="Wilgotność gleby (m³/m³)",
                line=dict(color="#8D6E63", width=2.4),
                marker=dict(size=5),
                hovertemplate="%{y:.3f} m³/m³<extra>Gleba 3–9 cm</extra>",
            ),
            secondary_y=True,
        )
        fig_hum.add_hline(
            y=80,
            line_dash="dash",
            line_color="#E74C3C",
            line_width=1.2,
            annotation_text="Próg grzybowy (80%)",
            annotation_position="top left",
            annotation_font_size=10,
            secondary_y=False,
        )
        add_today_line(fig_hum, today, w_df["date_dt"])
        fig_hum.update_layout(
            height=330,
            hovermode="x unified",
            margin=dict(l=10, r=15, t=55, b=10),
            legend=dict(orientation="h", yanchor="bottom", y=1.06, xanchor="left", x=0),
        )
        fig_hum.update_yaxes(title_text="Powietrze (%)", range=[0, 105], secondary_y=False)
        fig_hum.update_yaxes(title_text="Gleba (m³/m³)", secondary_y=True)
        st.plotly_chart(fig_hum, use_container_width=True)

        # --- Tabela szczegółowa ---
        st.subheader("📅 Tabela dni i prognoza")
        table_df = pd.DataFrame(
            {
                "Data": w_df["weather_date"].apply(lambda d: d.strftime("%d.%m.%Y")),
                "Dzień": w_df["weather_date"].apply(lambda d: WEEKDAY_SHORT[d.weekday()]),
                "Pogoda": w_df["weather_code"].apply(wmo_label),
                "Min °C": w_df["temp_min"].round(1),
                "Max °C": w_df["temp_max"].round(1),
                "Gleba °C": w_df["soil_temp_6cm_mean"].round(1),
                "Opady mm": w_df["precipitation_mm"].round(1),
                "Bilans mm": w_df["water_balance_mm"].round(1),
                "Wiatr śr.": w_df["wind_speed_mean_kmh"].round(1),
                "Porywy": w_df["wind_gusts_max_kmh"].round(0),
                "Wilg. %": w_df["humidity_mean"].round(0),
                "Gleba m³/m³": w_df["soil_moisture_3_9cm_mean"].round(3),
                "Typ": w_df["is_forecast"].map({True: "Prognoza", False: "Historia"}).fillna("—"),
            }
        )
        st.dataframe(table_df, hide_index=True, use_container_width=True)

        last_fetch = w_df["fetched_at"].dropna()
        if not last_fetch.empty:
            st.caption(f"Ostatnia aktualizacja z Open-Meteo: {format_dt_warsaw(last_fetch.max())}")

    # --- Historia ostrzeżeń IMGW ---
    with st.expander("📜 Historia ostrzeżeń IMGW (ostatnie 20)"):
        alerts_hist_df = fetch_df(
            """
            SELECT event_name, severity, probability, valid_from, valid_to,
                   notified_at, description
            FROM weather_alerts
            ORDER BY valid_from DESC NULLS LAST, fetched_at DESC
            LIMIT 20;
            """
        )
        if alerts_hist_df.empty:
            st.caption("Brak zapisanych ostrzeżeń IMGW w bazie.")
        else:
            hist_table = pd.DataFrame(
                {
                    "Zdarzenie": alerts_hist_df["event_name"],
                    "St.": alerts_hist_df["severity"],
                    "Prawdop. %": alerts_hist_df["probability"],
                    "Od": alerts_hist_df["valid_from"].apply(format_dt_warsaw),
                    "Do": alerts_hist_df["valid_to"].apply(format_dt_warsaw),
                    "Wysłano na Discorda": alerts_hist_df["notified_at"].apply(
                        lambda x: format_dt_warsaw(x) if pd.notna(x) else "Nie"
                    ),
                    "Opis": alerts_hist_df["description"].fillna(""),
                }
            )
            st.dataframe(hist_table, hide_index=True, use_container_width=True)

# ---------- TAB 2b: MAPA OGRODU ----------
with tab_mapa:
    if "grid_msg" in st.session_state:
        st.success(st.session_state.pop("grid_msg"))
    if "grid_reload_token" not in st.session_state:
        st.session_state["grid_reload_token"] = 0

    mc1, mc2, mc3 = st.columns([1, 1.4, 1.4])
    map_year = int(
        mc1.number_input(
            "Rok",
            min_value=2025,
            max_value=2035,
            value=today.year,
            step=1,
            key="map_year",
        )
    )
    map_season = mc2.selectbox(
        "Sezon nasadzeń",
        list(SEASON_LABELS.keys()),
        format_func=lambda k: SEASON_LABELS[k],
        index=1,
        key="map_season",
    )
    show_ghost = mc3.toggle(
        f"Podgląd {map_year - 1} (płodozmian)",
        value=False,
        key="map_show_ghost",
    )

    grid_w, grid_h, terrain_data, plants_data, terrain_inherited = load_garden_layout(
        map_year, map_season
    )
    if terrain_inherited:
        st.caption(
            f"Teren na {map_year} skopiowano podglądowo z ostatniego zapisanego roku — "
            f"kliknij **Zapisz układ**, żeby utrwalić."
        )

    ghost_plants = {}
    if show_ghost:
        _, _, _, ghost_plants, _ = load_garden_layout(map_year - 1, map_season)
        if not ghost_plants:
            st.caption(f"Brak zapisanych nasadzeń z {map_year - 1} ({SEASON_LABELS[map_season]}).")

    with st.expander("⚙️ Wymiary siatki i szablon startowy"):
        st.caption(
            f"Aktualnie: **{grid_w / 10:.1f} × {grid_h / 10:.1f} m** "
            f"({grid_w} × {grid_h} kafelków po 10 cm)."
        )
        ec1, ec2, ec3 = st.columns([1, 1, 1.4])
        new_w_m = ec1.number_input("Szerokość (m)", min_value=5, max_value=30, value=max(5, grid_w // 10), step=1)
        new_h_m = ec2.number_input("Długość (m)", min_value=5, max_value=30, value=max(5, grid_h // 10), step=1)
        if ec3.button("Zastosuj wymiary", use_container_width=True):
            nw, nh = int(new_w_m * 10), int(new_h_m * 10)
            t_trim = {
                k: v for k, v in terrain_data.items()
                if int(k.split(",")[0]) < nw and int(k.split(",")[1]) < nh
            }
            p_trim = {
                k: v for k, v in plants_data.items()
                if int(k.split(",")[0]) < nw and int(k.split(",")[1]) < nh
            }
            save_garden_layout(map_year, map_season, nw, nh, t_trim, p_trim)
            st.session_state["grid_reload_token"] += 1
            st.session_state["grid_msg"] = f"Zmieniono wymiary siatki na {nw / 10:.0f} × {nh / 10:.0f} m."
            st.rerun()

        if st.button(
            "Wstaw szablon startowy (poletko 2×5 m + ścieżka 1 m + foliówka 2×5 m)",
            use_container_width=True,
        ):
            starter = make_starter_terrain(grid_w, grid_h)
            save_garden_layout(map_year, map_season, grid_w, grid_h, starter, plants_data)
            st.session_state["grid_reload_token"] += 1
            st.session_state["grid_msg"] = "Wstawiono szablon startowy na środku siatki."
            st.rerun()

    plants_meta = build_plants_meta(plants_df)
    layout_key = f"{map_year}_{map_season}"

    result = garden_grid(
        widthTiles=grid_w,
        heightTiles=grid_h,
        layoutKey=layout_key,
        reloadToken=st.session_state["grid_reload_token"],
        terrain=terrain_data,
        plants=plants_data,
        plantsList=plants_meta,
        ghostPlants=ghost_plants,
        showGhost=show_ghost,
        key="garden_grid_canvas",
    )

    if isinstance(result, dict) and result.get("action") == "save":
        nonce = result.get("nonce")
        if nonce != st.session_state.get("last_grid_nonce"):
            save_garden_layout(
                map_year,
                map_season,
                int(result.get("widthTiles", grid_w)),
                int(result.get("heightTiles", grid_h)),
                result.get("terrain", {}),
                result.get("plants", {}),
            )
            st.session_state["last_grid_nonce"] = nonce
            terrain_data = result.get("terrain", {})
            plants_data = result.get("plants", {})
            st.success(f"Zapisano układ ({map_year}, {SEASON_LABELS[map_season]}).")

    # Podsumowanie powierzchni (1 kafelek = 0,01 m²)
    st.subheader("Powierzchnia na mapie")
    sc1, sc2 = st.columns(2)
    with sc1:
        if terrain_data:
            t_counts = pd.Series(list(terrain_data.values())).value_counts()
            t_df = pd.DataFrame(
                {
                    "Strefa": [TERRAIN_LABELS.get(k, k) for k in t_counts.index],
                    "m²": (t_counts.values * 0.01).round(2),
                }
            )
            st.dataframe(t_df, hide_index=True, use_container_width=True)
        else:
            st.caption("Brak narysowanego terenu — użyj pędzla lub wstaw szablon startowy.")

    with sc2:
        if plants_data:
            id_to_lbl = {p["id"]: p["label"] for p in plants_meta}
            p_counts = pd.Series(list(plants_data.values())).value_counts()
            p_df = pd.DataFrame(
                {
                    "Roślina": [id_to_lbl.get(int(k), f"ID {k}") for k in p_counts.index],
                    "m²": (p_counts.values * 0.01).round(2),
                }
            )
            st.dataframe(p_df, hide_index=True, use_container_width=True)
        else:
            st.caption("Brak posadzonych roślin w tym sezonie.")

# ---------- TAB 3: PLANER ----------
with tab_planer:
    with st.expander("➕ Dodaj nowe zadanie"):
        target_choices = ["(Wpisz własną nazwę)"] + list(plant_options.keys())
        chosen_target = st.selectbox(
            "Dotyczy rośliny / obszaru",
            target_choices,
            key="new_task_target_select",
        )

        with st.form("add_task_form", clear_on_submit=True):
            tc1, tc2 = st.columns(2)
            task_year = tc1.number_input(
                "Rok",
                min_value=2025,
                max_value=2035,
                value=today.year,
                step=1,
            )
            task_month_name = tc2.selectbox(
                "Miesiąc",
                [MONTH_NAMES[m] for m in range(1, 13)],
                index=today.month - 1,
            )

            default_week = today.isocalendar()[1]
            tw1, tw2 = st.columns(2)
            week_start = tw1.number_input(
                "Tydzień od", min_value=1, max_value=53, value=default_week, step=1
            )
            week_end = tw2.number_input(
                "Tydzień do", min_value=1, max_value=53, value=default_week, step=1
            )

            custom_target = ""
            if chosen_target == "(Wpisz własną nazwę)":
                custom_target = st.text_input(
                    "Nazwa rośliny lub obszaru",
                    placeholder="np. Poletko, Wszystkie truskawki, Czosnek",
                )

            task_action = st.text_input(
                "Zadanie do wykonania",
                placeholder="np. Podlać nawozem, Wysiać rozsadę",
            )
            submitted_task = st.form_submit_button(
                "Zapisz zadanie", use_container_width=True
            )

            if submitted_task:
                final_target = (
                    custom_target.strip()
                    if chosen_target == "(Wpisz własną nazwę)"
                    else chosen_target
                )
                final_action = task_action.strip()

                if not final_target or not final_action:
                    st.error("Uzupełnij oba pola: czego dotyczy oraz treść zadania.")
                elif week_end < week_start:
                    st.error("„Tydzień do” nie może być mniejszy niż „Tydzień od”.")
                else:
                    task_month_num = next(
                        k for k, v in MONTH_NAMES.items() if v == task_month_name
                    )
                    execute_sql(
                        """
                        INSERT INTO planner_tasks
                            (year, month_num, week_start, week_end, target_label, action, is_done)
                        VALUES (%s, %s, %s, %s, %s, %s, FALSE);
                        """,
                        (
                            int(task_year),
                            task_month_num,
                            int(week_start),
                            int(week_end),
                            final_target,
                            final_action,
                        ),
                    )
                    st.success(f"Dodano zadanie: {final_target} — {final_action}.")

    years_df = fetch_df("SELECT DISTINCT year FROM planner_tasks ORDER BY year DESC;")
    years = (
        [int(y) for y in years_df["year"].tolist()]
        if not years_df.empty
        else [today.year]
    )

    col1, col2 = st.columns(2)
    selected_year = col1.selectbox("Rok", years, index=0)
    month_choices = ["Wszystkie"] + [MONTH_NAMES[m] for m in range(1, 13)]
    selected_month = col2.selectbox("Miesiąc", month_choices, index=0)
    only_todo = st.toggle("Pokaż tylko niezrobione", value=False)

    sql = """
        SELECT id, month_num, week_start, week_end, target_label, action, is_done
        FROM planner_tasks
        WHERE year = %s
    """
    params = [selected_year]

    if selected_month != "Wszystkie":
        m_num = next(k for k, v in MONTH_NAMES.items() if v == selected_month)
        sql += " AND month_num = %s"
        params.append(m_num)
    if only_todo:
        sql += " AND NOT is_done"

    sql += " ORDER BY month_num, week_start, id;"
    tasks_df = fetch_df(sql, tuple(params))

    if tasks_df.empty:
        st.info("Brak zadań dla wybranych filtrów.")
    else:
        for row in tasks_df.itertuples():
            week_txt = (
                f"tydz. {row.week_start}"
                if row.week_start == row.week_end
                else f"tydz. {row.week_start}–{row.week_end}"
            )
            label = f"**{row.target_label}** — {row.action}  \n_{MONTH_NAMES[row.month_num]}, {week_txt}_"
            st.checkbox(
                label,
                value=bool(row.is_done),
                key=f"task_{row.id}",
                on_change=toggle_task,
                args=(int(row.id),),
            )

# ---------- TAB 4: ZBIORY ----------
with tab_zbiory:
    st.subheader("Dodaj zbiór")
    chosen_label = st.selectbox(
        "Roślina / odmiana", list(plant_options.keys()), key="harvest_plant"
    )
    plant_id, default_unit = plant_options[chosen_label]
    default_idx = UNITS.index(default_unit) if default_unit in UNITS else 0
    unit = st.selectbox(
        "Jednostka", UNITS, index=default_idx, key=f"harvest_unit_{plant_id}"
    )

    with st.form("add_harvest_form", clear_on_submit=True):
        harvest_date = st.date_input("Data zbioru", value=today)
        if unit == "g":
            qty = st.number_input(
                "Ilość (g)", min_value=1.0, value=250.0, step=10.0, format="%.0f"
            )
        elif unit == "kg":
            qty = st.number_input(
                "Ilość (kg)", min_value=0.001, value=0.5, step=0.1, format="%.3f"
            )
        else:
            qty = st.number_input(
                f"Ilość ({unit})", min_value=0.5, value=1.0, step=1.0, format="%.1f"
            )

        submitted = st.form_submit_button("Zapisz zbiór", use_container_width=True)
        if submitted:
            iso_week = harvest_date.isocalendar()[1]
            execute_sql(
                """
                INSERT INTO harvests (year, month_num, week_num, plant_id, quantity, unit, harvested_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s);
                """,
                (
                    harvest_date.year,
                    harvest_date.month,
                    iso_week,
                    plant_id,
                    qty,
                    unit,
                    harvest_date,
                ),
            )
            st.success(f"Zapisano: {chosen_label} ({qty:g} {unit}).")

    st.subheader("Ostatnie zbiory")
    recent_h = fetch_df(
        """
        SELECT year AS rok, week_num AS tydz, species AS roślina, variety AS odmiana,
               quantity AS ilość, unit AS jedn, market_value AS wartość_zł, value_status AS status
        FROM v_harvests_valued
        ORDER BY year DESC, week_num DESC, id DESC
        LIMIT 10;
        """
    )
    st.dataframe(recent_h, hide_index=True)

# ---------- TAB 5: KOSZTY ----------
with tab_koszty:
    st.subheader("Dodaj wydatek")
    cat_label = st.radio("Kategoria", ["Roślina", "Infrastruktura"], horizontal=True)
    cost_category = "plant" if cat_label == "Roślina" else "infrastructure"

    cost_plant_id = None
    if cost_category == "plant":
        c_label = st.selectbox(
            "Roślina / odmiana", list(plant_options.keys()), key="cost_plant"
        )
        cost_plant_id, _ = plant_options[c_label]

    with st.form("add_cost_form", clear_on_submit=True):
        cost_date = st.date_input("Data zakupu", value=today)
        amount = st.number_input(
            "Kwota (zł)", min_value=0.01, value=10.0, step=1.0, format="%.2f"
        )
        description = st.text_input(
            "Opis (opcjonalnie)"
            if cost_category == "plant"
            else "Opis (np. Kurier, Agrofolia)"
        )
        submitted_cost = st.form_submit_button("Zapisz koszt", use_container_width=True)
        if submitted_cost:
            iso_week = cost_date.isocalendar()[1]
            execute_sql(
                """
                INSERT INTO costs (year, month_num, week_num, cost_category, plant_id, description, amount)
                VALUES (%s, %s, %s, %s, %s, %s, %s);
                """,
                (
                    cost_date.year,
                    cost_date.month,
                    iso_week,
                    cost_category,
                    cost_plant_id,
                    description.strip() or None,
                    amount,
                ),
            )
            st.success(f"Zapisano koszt: {amount:.2f} zł.")

    st.subheader("Ostatnie koszty")
    recent_c = fetch_df(
        """
        SELECT c.year AS rok, c.week_num AS tydz, c.cost_category AS kategoria,
               COALESCE(p.species || ' – ' || p.variety, c.description, '-') AS pozycja,
               c.amount AS kwota_zł
        FROM costs c
        LEFT JOIN plants p ON p.id = c.plant_id
        ORDER BY c.year DESC, c.week_num DESC, c.id DESC
        LIMIT 10;
        """
    )
    st.dataframe(recent_c, hide_index=True)

# ---------- TAB 6: CENNIK I ROŚLINY ----------
with tab_cennik:
    if "plant_added_msg" in st.session_state:
        st.success(st.session_state.pop("plant_added_msg"))

    st.subheader("Dodaj lub zaktualizuj cenę")
    pc1, pc2 = st.columns([1, 2])
    price_year = int(
        pc1.number_input(
            "Rok cennika",
            min_value=2025,
            max_value=2035,
            value=today.year,
            step=1,
            key="price_year_input",
        )
    )
    price_plant_label = pc2.selectbox(
        "Roślina / odmiana", list(plant_options.keys()), key="price_plant_select"
    )
    price_plant_id, price_default_unit = plant_options[price_plant_label]

    existing_price_df = fetch_df(
        "SELECT market_price, unit FROM prices WHERE year = %s AND plant_id = %s;",
        (price_year, price_plant_id),
    )
    if not existing_price_df.empty:
        cur_price = float(existing_price_df.iloc[0]["market_price"])
        cur_unit = existing_price_df.iloc[0]["unit"]
        st.caption(
            f"Aktualna cena na {price_year}: **{fmt_pln(cur_price)} / {cur_unit}** "
            f"(zapisanie nadpisze tę cenę)."
        )
    else:
        cur_price = 10.0
        cur_unit = price_default_unit
        st.caption(
            f"Brak ceny dla tej rośliny na {price_year} — zostanie dodana nowa pozycja."
        )

    unit_idx = UNITS.index(cur_unit) if cur_unit in UNITS else 0
    price_unit = st.selectbox(
        "Jednostka cennika",
        UNITS,
        index=unit_idx,
        key=f"price_unit_{price_year}_{price_plant_id}",
    )

    with st.form(f"upsert_price_form_{price_year}_{price_plant_id}"):
        market_price = st.number_input(
            f"Cena sklepowa (zł / {price_unit})",
            min_value=0.01,
            value=cur_price,
            step=0.50,
            format="%.2f",
        )
        submitted_price = st.form_submit_button(
            "Zapisz cenę", use_container_width=True
        )
        if submitted_price:
            status = upsert_price(
                price_year, price_plant_id, float(market_price), price_unit
            )
            verb = "Zaktualizowano" if status == "updated" else "Dodano"
            st.success(
                f"{verb} cenę ({price_year}): {price_plant_label} — "
                f"{fmt_pln(market_price)} / {price_unit}."
            )

    st.subheader("Aktualny cennik")
    price_years_df = fetch_df("SELECT DISTINCT year FROM prices ORDER BY year DESC;")
    price_year_choices = ["Wszystkie"] + [
        int(y) for y in price_years_df["year"].tolist()
    ]
    filter_price_year = st.selectbox(
        "Filtruj cennik po roku", price_year_choices, index=0, key="filter_price_year"
    )

    if filter_price_year == "Wszystkie":
        prices_table = fetch_df(
            """
            SELECT pr.year AS rok, p.species AS roślina, p.variety AS odmiana,
                   pr.market_price AS cena_zł, pr.unit AS jedn
            FROM prices pr
            JOIN plants p ON p.id = pr.plant_id
            ORDER BY pr.year DESC, p.species, p.variety;
            """
        )
    else:
        prices_table = fetch_df(
            """
            SELECT pr.year AS rok, p.species AS roślina, p.variety AS odmiana,
                   pr.market_price AS cena_zł, pr.unit AS jedn
            FROM prices pr
            JOIN plants p ON p.id = pr.plant_id
            WHERE pr.year = %s
            ORDER BY p.species, p.variety;
            """,
            (int(filter_price_year),),
        )

    if prices_table.empty:
        st.info("Brak wpisów w cenniku dla wybranego roku.")
    else:
        st.dataframe(prices_table, hide_index=True)

    st.divider()
    st.subheader("🌱 Katalog roślin")
    with st.expander("➕ Dodaj nową roślinę / odmianę"):
        with st.form("add_plant_form", clear_on_submit=True):
            np1, np2 = st.columns(2)
            new_species = np1.text_input("Gatunek", placeholder="np. Pomidor")
            new_variety = np2.text_input("Odmiana", placeholder="np. Malinowy")
            new_default_unit = st.selectbox(
                "Domyślna jednostka", UNITS, index=0
            )
            submitted_plant = st.form_submit_button(
                "Dodaj roślinę", use_container_width=True
            )
            if submitted_plant:
                sp = new_species.strip()
                vr = new_variety.strip()
                if not sp or not vr:
                    st.error("Wpisz zarówno gatunek, jak i odmianę.")
                else:
                    dup_df = fetch_df(
                        """
                        SELECT id FROM plants
                        WHERE lower(species) = lower(%s) AND lower(variety) = lower(%s);
                        """,
                        (sp, vr),
                    )
                    if not dup_df.empty:
                        st.warning(f"Roślina „{sp} – {vr}” już istnieje w bazie.")
                    else:
                        execute_sql(
                            """
                            INSERT INTO plants (species, variety, default_unit)
                            VALUES (%s, %s, %s);
                            """,
                            (sp, vr, new_default_unit),
                        )
                        st.session_state["plant_added_msg"] = (
                            f"Dodano roślinę: {sp} – {vr} (domyślnie: {new_default_unit})."
                        )
                        st.rerun()

    st.dataframe(
        plants_df[["species", "variety", "default_unit"]].rename(
            columns={
                "species": "roślina",
                "variety": "odmiana",
                "default_unit": "domyślna_jedn",
            }
        ),
        hide_index=True,
    )