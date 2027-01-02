ALTER TABLE weather_daily
    ADD COLUMN IF NOT EXISTS wind_speed_mean_kmh NUMERIC(5,2);