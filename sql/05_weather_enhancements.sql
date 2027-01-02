ALTER TABLE weather_daily
    ADD COLUMN IF NOT EXISTS humidity_mean NUMERIC(5,2);

CREATE TABLE IF NOT EXISTS alert_history (
    alert_key TEXT PRIMARY KEY,
    last_sent_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);