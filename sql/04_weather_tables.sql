BEGIN;

-- Dzienne dane pogodowe i agrotechniczne z Open-Meteo (historia + prognoza)
CREATE TABLE IF NOT EXISTS weather_daily (
    weather_date DATE PRIMARY KEY,
    temp_min NUMERIC(5, 2),
    temp_max NUMERIC(5, 2),
    precipitation_mm NUMERIC(6, 2),
    et0_mm NUMERIC(6, 2),
    water_balance_mm NUMERIC(6, 2) GENERATED ALWAYS AS (precipitation_mm - et0_mm) STORED,
    wind_gusts_max_kmh NUMERIC(5, 2),
    soil_temp_6cm_mean NUMERIC(5, 2),
    soil_moisture_3_9cm_mean NUMERIC(5, 4),
    weather_code INTEGER,
    is_forecast BOOLEAN NOT NULL DEFAULT TRUE,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Ostrzeżenia meteorologiczne z IMGW-PIB
CREATE TABLE IF NOT EXISTS weather_alerts (
    alert_id TEXT PRIMARY KEY,
    event_name TEXT NOT NULL,
    severity INTEGER,
    probability INTEGER,
    valid_from TIMESTAMPTZ,
    valid_to TIMESTAMPTZ,
    description TEXT,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    notified_at TIMESTAMPTZ
);

COMMIT;