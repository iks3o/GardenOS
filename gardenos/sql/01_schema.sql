-- Słownik roślin i odmian (koniec z literówkami)
CREATE TABLE plants (
    id SERIAL PRIMARY KEY,
    species VARCHAR(100) NOT NULL,
    variety VARCHAR(100) NOT NULL,
    default_unit VARCHAR(20) NOT NULL DEFAULT 'szt',
    UNIQUE (species, variety)
);

-- Cennik rynkowy per rok
CREATE TABLE prices (
    id SERIAL PRIMARY KEY,
    plant_id INT NOT NULL REFERENCES plants(id) ON DELETE CASCADE,
    year SMALLINT NOT NULL,
    market_price NUMERIC(10, 2) NOT NULL,
    unit VARCHAR(20) NOT NULL DEFAULT 'szt',
    UNIQUE (plant_id, year)
);

-- Zadania z planera (zakresy tygodni jako liczby -> łatwe filtrowanie w SQL/Airflow)
CREATE TABLE planner_tasks (
    id SERIAL PRIMARY KEY,
    year SMALLINT NOT NULL,
    month_num SMALLINT NOT NULL CHECK (month_num BETWEEN 1 AND 12),
    week_start SMALLINT NOT NULL CHECK (week_start BETWEEN 1 AND 53),
    week_end SMALLINT NOT NULL CHECK (week_end BETWEEN 1 AND 53),
    plant_id INT REFERENCES plants(id) ON DELETE SET NULL,
    target_label VARCHAR(150) NOT NULL,
    action TEXT NOT NULL,
    is_done BOOLEAN NOT NULL DEFAULT FALSE,
    done_at TIMESTAMPTZ
);

-- Koszty z podziałem na rośliny i infrastrukturę
CREATE TABLE costs (
    id SERIAL PRIMARY KEY,
    year SMALLINT NOT NULL,
    month_num SMALLINT NOT NULL CHECK (month_num BETWEEN 1 AND 12),
    week_num SMALLINT CHECK (week_num BETWEEN 1 AND 53),
    cost_category VARCHAR(30) NOT NULL CHECK (cost_category IN ('plant', 'infrastructure')),
    plant_id INT REFERENCES plants(id) ON DELETE SET NULL,
    description VARCHAR(150),
    amount NUMERIC(10, 2) NOT NULL
);

-- Zbiory (bez kolumny 'wartość' — wylicza ją widok niżej)
CREATE TABLE harvests (
    id SERIAL PRIMARY KEY,
    year SMALLINT NOT NULL,
    month_num SMALLINT NOT NULL CHECK (month_num BETWEEN 1 AND 12),
    week_num SMALLINT CHECK (week_num BETWEEN 1 AND 53),
    plant_id INT NOT NULL REFERENCES plants(id) ON DELETE RESTRICT,
    quantity NUMERIC(10, 2) NOT NULL,
    unit VARCHAR(20) NOT NULL DEFAULT 'szt',
    harvested_at DATE DEFAULT CURRENT_DATE
);

-- Widok łączący zbiory z cennikiem z odpowiedniego roku
CREATE OR REPLACE VIEW v_harvests_valued AS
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
    ROUND(h.quantity * COALESCE(pr.market_price, 0), 2) AS market_value
FROM harvests h
JOIN plants p ON p.id = h.plant_id
LEFT JOIN prices pr ON pr.plant_id = h.plant_id AND pr.year = h.year;