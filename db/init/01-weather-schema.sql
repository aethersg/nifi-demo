CREATE TABLE IF NOT EXISTS weather_measurements (
    ingest_id BIGSERIAL PRIMARY KEY,
    ts TEXT NOT NULL,
    station_id TEXT NOT NULL,
    site_id TEXT NOT NULL,
    fleet TEXT NOT NULL,
    location TEXT NOT NULL,
    poa_irradiance_wm2 DOUBLE PRECISION NOT NULL,
    ghi_wm2 DOUBLE PRECISION NOT NULL,
    dni_wm2 DOUBLE PRECISION NOT NULL,
    ambient_temperature_c DOUBLE PRECISION NOT NULL,
    module_temperature_c DOUBLE PRECISION NOT NULL,
    wind_speed_mps DOUBLE PRECISION NOT NULL,
    wind_direction_deg DOUBLE PRECISION NOT NULL,
    humidity_pct DOUBLE PRECISION NOT NULL,
    source_topic TEXT NOT NULL DEFAULT 'weather',
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE VIEW weather_measurements_typed AS
SELECT
    ingest_id,
    ts::TIMESTAMPTZ AS event_ts,
    ts AS source_ts,
    station_id,
    site_id,
    fleet,
    location,
    poa_irradiance_wm2,
    ghi_wm2,
    dni_wm2,
    ambient_temperature_c,
    module_temperature_c,
    wind_speed_mps,
    wind_direction_deg,
    humidity_pct,
    source_topic,
    ingested_at
FROM weather_measurements;

CREATE INDEX IF NOT EXISTS idx_weather_measurements_ts
    ON weather_measurements (ts DESC);

CREATE INDEX IF NOT EXISTS idx_weather_measurements_site_ts
    ON weather_measurements (site_id, ts DESC);
