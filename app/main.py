import datetime
import decimal
import os

import altair as alt
import pandas as pd
import psycopg2
import streamlit as st

MONTH_NAMES = {
    1: "Styczeń", 2: "Luty", 3: "Marzec", 4: "Kwiecień",
    5: "Maj", 6: "Czerwiec", 7: "Lipiec", 8: "Sierpień",
    9: "Wrzesień", 10: "Październik", 11: "Listopad", 12: "Grudzień",
}
UNITS = ["kg", "g", "szt", "pęczek"]
MOON_NAMES = [
    "Nów", "Sierp przybywający", "Pierwsza kwadra", "Rosnący garb",
    "Pełnia", "Znikający garb", "Ostatnia kwadra", "Znikający sierp",
]
MOON_EMOJIS = ["🌑", "🌒", "🌓", "🌔", "🌕", "🌖", "🌗", "🌘"]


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


st.set_page_config(page_title="GardenOS", page_icon="🌱", layout="centered")
st.title("🌱 GardenOS")

plants_df = fetch_df(
    "SELECT id, species, variety, default_unit FROM plants ORDER BY species, variety;"
)
plant_options = {
    f"{row.species} – {row.variety}": (int(row.id), row.default_unit)
    for row in plants_df.itertuples()
}

tab_dashboard, tab_planer, tab_zbiory, tab_koszty, tab_cennik = st.tabs(
    ["📊 Dashboard", "✅ Planer", "🧺 Zbiory", "💸 Koszty", "🏷️ Cennik"]
)

# ---------- TAB 1: DASHBOARD ----------
with tab_dashboard:
    today = datetime.date.today()
    iso_week = today.isocalendar()[1]
    m_emoji, m_name = moon_phase(today)

    h1, h2, h3 = st.columns([1, 1, 1.8])
    h1.metric("Dzisiaj", today.strftime("%d.%m.%Y"))
    h2.metric("Tydzień roku", f"T{iso_week}")
    h3.metric("Księżyc", f"{m_emoji} {m_name}")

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
                plant_sum_df["species"] + " – " + plant_sum_df["variety"]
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

# ---------- TAB 2: PLANER ----------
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
                value=datetime.date.today().year,
                step=1,
            )
            task_month_name = tc2.selectbox(
                "Miesiąc",
                [MONTH_NAMES[m] for m in range(1, 13)],
                index=datetime.date.today().month - 1,
            )

            default_week = datetime.date.today().isocalendar()[1]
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
        else [datetime.date.today().year]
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

# ---------- TAB 3: ZBIORY ----------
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
        harvest_date = st.date_input("Data zbioru", value=datetime.date.today())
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

# ---------- TAB 4: KOSZTY ----------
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
        cost_date = st.date_input("Data zakupu", value=datetime.date.today())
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

# ---------- TAB 5: CENNIK I ROŚLINY ----------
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
            value=datetime.date.today().year,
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