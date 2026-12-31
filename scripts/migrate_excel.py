import datetime
import os
import re
import sys
from pathlib import Path

import openpyxl
import psycopg2
from dotenv import load_dotenv

MONTH_MAP = {
    "styczeń": 1, "luty": 2, "marzec": 3, "kwiecień": 4,
    "maj": 5, "czerwiec": 6, "lipiec": 7, "sierpień": 8,
    "wrzesień": 9, "październik": 10, "listopad": 11, "grudzień": 12,
}

VARIETY_FIXES = {
    ("Truskawka", "Florence"): "Florencja",
    ("Dynia", "Piżmowa"): "Butternut",
}

NON_PLANT_SPECIES = {"Infrastruktura", "Ogródek", "Przedplon"}
GENERIC_VARIETIES = {
    "Wszystkie odmiany", "Kurier", "Foliówka",
    "Poletko i foliówka", "Rzodkiewka itp.",
}


def clean_str(val):
    return str(val).strip() if val is not None else None


def normalize_pair(species, variety):
    sp, var = clean_str(species), clean_str(variety)
    if (sp, var) in VARIETY_FIXES:
        var = VARIETY_FIXES[(sp, var)]
    return sp, var


def parse_weeks(val):
    nums = [int(x) for x in re.findall(r"\d+", str(val))]
    return (min(nums), max(nums)) if nums else (None, None)


def read_table(ws, col_start, col_end, skip_zero_only=False):
    rows = []
    for r in range(4, ws.max_row + 1):
        vals = [ws.cell(r, c).value for c in range(col_start, col_end + 1)]
        if skip_zero_only:
            if not any(v is not None and v != 0 for v in vals):
                continue
        elif not any(v is not None for v in vals):
            continue
        rows.append(vals)
    return rows


def main():
    load_dotenv()
    reset = "--reset" in sys.argv

    excel_path = Path("data/planer_ogrodka.xlsx")
    if not excel_path.exists():
        sys.exit(f"Nie znaleziono pliku: {excel_path}")

    wb = openpyxl.load_workbook(excel_path, data_only=True)
    ws = wb["Baza Danych"]

    planer_rows = read_table(ws, 2, 8)
    koszty_rows = read_table(ws, 10, 15)
    zbiory_rows = read_table(ws, 17, 24, skip_zero_only=True)
    cennik_rows = read_table(ws, 26, 30)

    # 1. Zbieramy unikalny słownik roślin (species, variety) -> default_unit
    plants_dict = {}
    for _, sp, var, _, unit in cennik_rows:
        plants_dict[normalize_pair(sp, var)] = clean_str(unit) or "szt"
    for _, _, _, sp, var, _, _, unit in zbiory_rows:
        plants_dict.setdefault(normalize_pair(sp, var), clean_str(unit) or "szt")
    for _, _, _, sp, var, _ in koszty_rows:
        sp, var = normalize_pair(sp, var)
        if sp not in NON_PLANT_SPECIES and var not in GENERIC_VARIETIES:
            plants_dict.setdefault((sp, var), "szt")
    for _, _, _, sp, var, _, _ in planer_rows:
        sp, var = normalize_pair(sp, var)
        if sp not in NON_PLANT_SPECIES and var not in GENERIC_VARIETIES:
            plants_dict.setdefault((sp, var), "szt")

    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5433"),
        dbname=os.getenv("POSTGRES_DB", "gardenos"),
        user=os.getenv("POSTGRES_USER", "gardenos"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )

    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM plants;")
                if cur.fetchone()[0] > 0:
                    if not reset:
                        print("Baza zawiera już dane. Jeśli chcesz ją wyczyścić i załadować ponownie, użyj flagi --reset.")
                        return
                    cur.execute(
                        "TRUNCATE TABLE harvests, costs, planner_tasks, prices, plants RESTART IDENTITY CASCADE;"
                    )

                # Insert plants
                plant_ids = {}
                for (sp, var), unit in sorted(plants_dict.items()):
                    cur.execute(
                        "INSERT INTO plants (species, variety, default_unit) VALUES (%s, %s, %s) RETURNING id;",
                        (sp, var, unit),
                    )
                    plant_ids[(sp, var)] = cur.fetchone()[0]

                # Insert prices
                for year, sp, var, price, unit in cennik_rows:
                    sp, var = normalize_pair(sp, var)
                    cur.execute(
                        "INSERT INTO prices (plant_id, year, market_price, unit) VALUES (%s, %s, %s, %s);",
                        (plant_ids[(sp, var)], int(year), float(price), clean_str(unit) or "szt"),
                    )

                # Insert planner_tasks
                for year, month, week, sp, var, action, done in planer_rows:
                    sp, var = normalize_pair(sp, var)
                    m_num = MONTH_MAP[clean_str(month).lower()]
                    w_start, w_end = parse_weeks(week)
                    is_done = clean_str(done).lower() == "tak"
                    cur.execute(
                        """
                        INSERT INTO planner_tasks
                            (year, month_num, week_start, week_end, plant_id, target_label, action, is_done, done_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, CASE WHEN %s THEN NOW() ELSE NULL END);
                        """,
                        (
                            int(year), m_num, w_start, w_end,
                            plant_ids.get((sp, var)),
                            f"{sp} - {var}",
                            clean_str(action),
                            is_done, is_done,
                        ),
                    )

                # Insert costs
                for year, month, week, sp, var, amount in koszty_rows:
                    sp, var = normalize_pair(sp, var)
                    m_num = MONTH_MAP[clean_str(month).lower()]
                    category = "infrastructure" if sp == "Infrastruktura" else "plant"
                    cur.execute(
                        """
                        INSERT INTO costs
                            (year, month_num, week_num, cost_category, plant_id, description, amount)
                        VALUES (%s, %s, %s, %s, %s, %s, %s);
                        """,
                        (
                            int(year), m_num, int(week), category,
                            plant_ids.get((sp, var)),
                            var if category == "infrastructure" else None,
                            float(amount),
                        ),
                    )

                # Insert harvests (naprawia miesiąc na podstawie tygodnia ISO)
                for year, month, week, sp, var, qty, _, unit in zbiory_rows:
                    sp, var = normalize_pair(sp, var)
                    harvest_date = datetime.date.fromisocalendar(int(year), int(week), 1)
                    cur.execute(
                        """
                        INSERT INTO harvests
                            (year, month_num, week_num, plant_id, quantity, unit, harvested_at)
                        VALUES (%s, %s, %s, %s, %s, %s, %s);
                        """,
                        (
                            int(year), harvest_date.month, int(week),
                            plant_ids[(sp, var)], float(qty),
                            clean_str(unit) or "szt", harvest_date,
                        ),
                    )

                # Reconciliation check (porównanie z Excelem)
                cur.execute("SELECT SUM(market_value) FROM v_harvests_valued;")
                total_value = cur.fetchone()[0]
                cur.execute("SELECT SUM(amount), SUM(amount) FILTER (WHERE cost_category = 'plant') FROM costs;")
                total_cost, plant_cost = cur.fetchone()

        print(f"Załadowano: {len(plant_ids)} roślin, {len(cennik_rows)} cen, {len(planer_rows)} zadań, {len(koszty_rows)} kosztów, {len(zbiory_rows)} zbiorów.")
        print(f"Kontrola liczb -> Zbiory: {total_value:.2f} zł | Koszty całk.: {total_cost:.2f} zł | Zysk całk.: {total_value - total_cost:.2f} zł | Zysk operacyjny: {total_value - plant_cost:.2f} zł")
    finally:
        conn.close()


if __name__ == "__main__":
    main()