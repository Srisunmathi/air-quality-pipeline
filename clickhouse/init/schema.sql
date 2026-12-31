CREATE DATABASE IF NOT EXISTS airquality;

CREATE TABLE IF NOT EXISTS airquality.gold_features
(
    station_id String,
    date_local Date,
    parameter String,
    avg_value Float64,
    max_value Float64,
    min_value Float64,
    aqi_value Float64,
    rolling_7day_avg Float64,
    rolling_30day_avg Float64,
    created_at DateTime DEFAULT now()
)
ENGINE = MergeTree()
ORDER BY (station_id, date_local, parameter);
