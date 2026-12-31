BEGIN;

-- 1. Najpierw usuwamy widok, bo Postgres nie pozwoli zmienić typu kolumny używanej w widoku
DROP VIEW IF EXISTS v_harvests_valued;

-- 2. Większa precyzja (do 1 grama przy wpisywaniu w kg, np. 0.375)
ALTER TABLE harvests
    ALTER COLUMN quantity TYPE NUMERIC(10, 3);

-- 3. Blokada literówek w jednostkach (np. 'KG' albo 'szt.')
ALTER TABLE plants
    ADD CONSTRAINT chk_plants_unit CHECK (default_unit IN ('szt', 'kg', 'g', 'pęczek'));
ALTER TABLE prices
    ADD CONSTRAINT chk_prices_unit CHECK (unit IN ('szt', 'kg', 'g', 'pęczek'));
ALTER TABLE harvests
    ADD CONSTRAINT chk_harvests_unit CHECK (unit IN ('szt', 'kg', 'g', 'pęczek'));

-- 4. Domyślne jednostki pod 2027 (NIE zmienia historycznych rekordów z 2026)
UPDATE plants
SET default_unit = 'kg'
WHERE species IN ('Truskawka', 'Patison')
   OR (species = 'Dynia' AND variety IN ('Bambino', 'Butternut', 'Jack o''lantern'));

-- 5. Bezpieczny widok: przelicza g <-> kg i nie mnoży "szt" razy "zł/kg"
CREATE VIEW v_harvests_valued AS
WITH calc AS (
    SELECT
        h.id,
        h.year,
        h.month_num,
        h.week_num,
        p.species,
        p.variety,
        h.quantity,
        h.unit,
        pr.market_price,
        pr.unit AS price_unit,
        CASE
            WHEN pr.market_price IS NULL THEN NULL
            WHEN h.unit = pr.unit THEN h.quantity
            WHEN h.unit = 'g' AND pr.unit = 'kg' THEN h.quantity / 1000.0
            WHEN h.unit = 'kg' AND pr.unit = 'g' THEN h.quantity * 1000.0
            ELSE NULL
        END AS normalized_qty,
        CASE
            WHEN pr.market_price IS NULL THEN 'brak_ceny'
            WHEN h.unit = pr.unit
                 OR (h.unit = 'g' AND pr.unit = 'kg')
                 OR (h.unit = 'kg' AND pr.unit = 'g') THEN 'ok'
            ELSE 'zla_jednostka'
        END AS value_status
    FROM harvests h
    JOIN plants p ON p.id = h.plant_id
    LEFT JOIN prices pr ON pr.plant_id = h.plant_id AND pr.year = h.year
)
SELECT
    id,
    year,
    month_num,
    week_num,
    species,
    variety,
    quantity,
    unit,
    market_price,
    ROUND(normalized_qty * market_price, 2) AS market_value,
    price_unit,
    ROUND(normalized_qty, 3) AS normalized_qty,
    value_status
FROM calc;

COMMIT;