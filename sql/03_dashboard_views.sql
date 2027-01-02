BEGIN;

-- Podsumowanie całego ogrodu per rok (zysk całkowity vs operacyjny, ROI, flagi jakości danych)
CREATE OR REPLACE VIEW v_garden_summary AS
WITH h AS (
    SELECT
        year,
        COALESCE(SUM(market_value), 0) AS revenue,
        COUNT(*) FILTER (WHERE value_status = 'brak_ceny') AS missing_price_rows,
        COUNT(*) FILTER (WHERE value_status = 'zla_jednostka') AS unit_mismatch_rows
    FROM v_harvests_valued
    GROUP BY year
),
c AS (
    SELECT
        year,
        COALESCE(SUM(amount), 0) AS total_cost,
        COALESCE(SUM(amount) FILTER (WHERE cost_category = 'plant'), 0) AS plant_cost,
        COALESCE(SUM(amount) FILTER (WHERE cost_category = 'infrastructure'), 0) AS infra_cost
    FROM costs
    GROUP BY year
)
SELECT
    COALESCE(h.year, c.year) AS year,
    COALESCE(h.revenue, 0) AS revenue,
    COALESCE(c.total_cost, 0) AS total_cost,
    COALESCE(c.plant_cost, 0) AS plant_cost,
    COALESCE(c.infra_cost, 0) AS infra_cost,
    COALESCE(h.revenue, 0) - COALESCE(c.total_cost, 0) AS total_profit,
    COALESCE(h.revenue, 0) - COALESCE(c.plant_cost, 0) AS operational_profit,
    CASE
        WHEN COALESCE(c.total_cost, 0) > 0
        THEN ROUND(((COALESCE(h.revenue, 0) - c.total_cost) / c.total_cost) * 100, 2)
    END AS roi_total_pct,
    CASE
        WHEN COALESCE(c.plant_cost, 0) > 0
        THEN ROUND(((COALESCE(h.revenue, 0) - c.plant_cost) / c.plant_cost) * 100, 2)
    END AS roi_operational_pct,
    COALESCE(h.missing_price_rows, 0) AS missing_price_rows,
    COALESCE(h.unit_mismatch_rows, 0) AS unit_mismatch_rows
FROM h
FULL OUTER JOIN c ON c.year = h.year;

-- Podsumowanie per roślina i rok (TOP 5, karta rośliny, cena rynkowa vs koszt z ogrodu)
CREATE OR REPLACE VIEW v_plant_summary AS
WITH h AS (
    SELECT
        hv.year,
        p2.id AS plant_id,
        COALESCE(SUM(hv.market_value), 0) AS revenue,
        SUM(hv.normalized_qty) FILTER (WHERE hv.value_status = 'ok') AS ok_qty,
        CASE WHEN COUNT(DISTINCT hv.unit) = 1 THEN SUM(hv.quantity) END AS raw_qty,
        COALESCE(
            MAX(hv.price_unit) FILTER (WHERE hv.value_status = 'ok'),
            CASE WHEN COUNT(DISTINCT hv.unit) = 1 THEN MAX(hv.unit) END
        ) AS unit
    FROM v_harvests_valued hv
    JOIN plants p2 ON p2.species = hv.species AND p2.variety = hv.variety
    GROUP BY hv.year, p2.id
),
c AS (
    SELECT
        year,
        plant_id,
        COALESCE(SUM(amount), 0) AS cost
    FROM costs
    WHERE cost_category = 'plant' AND plant_id IS NOT NULL
    GROUP BY year, plant_id
)
SELECT
    COALESCE(h.year, c.year) AS year,
    p.id AS plant_id,
    p.species,
    p.variety,
    COALESCE(h.ok_qty, h.raw_qty, 0) AS total_qty,
    COALESCE(h.unit, pr.unit, p.default_unit) AS unit,
    pr.market_price,
    pr.unit AS price_unit,
    CASE
        WHEN h.ok_qty > 0
        THEN ROUND(COALESCE(c.cost, 0) / h.ok_qty, 2)
    END AS garden_unit_cost,
    COALESCE(h.revenue, 0) AS revenue,
    COALESCE(c.cost, 0) AS cost,
    COALESCE(h.revenue, 0) - COALESCE(c.cost, 0) AS profit,
    CASE
        WHEN COALESCE(c.cost, 0) > 0
        THEN ROUND(((COALESCE(h.revenue, 0) - c.cost) / c.cost) * 100, 2)
    END AS roi_pct
FROM h
FULL OUTER JOIN c ON c.year = h.year AND c.plant_id = h.plant_id
JOIN plants p ON p.id = COALESCE(h.plant_id, c.plant_id)
LEFT JOIN prices pr ON pr.plant_id = p.id AND pr.year = COALESCE(h.year, c.year);

COMMIT;