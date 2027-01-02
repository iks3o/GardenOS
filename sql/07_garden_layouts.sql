CREATE TABLE IF NOT EXISTS garden_base (
    year INT PRIMARY KEY,
    width_tiles INT NOT NULL DEFAULT 110 CHECK (width_tiles BETWEEN 20 AND 300),
    height_tiles INT NOT NULL DEFAULT 110 CHECK (height_tiles BETWEEN 20 AND 300),
    terrain_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS garden_plantings (
    year INT NOT NULL,
    season TEXT NOT NULL,
    plants_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (year, season),
    CHECK (season IN ('przedplon', 'glowny', 'poplon'))
);