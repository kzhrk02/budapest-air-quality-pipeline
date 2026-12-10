-- Databricks notebook source
CREATE TABLE IF NOT EXISTS workspace.airq.hourly_no2_weather (
  hour_utc         TIMESTAMP COMMENT 'Start of the hour in UTC (join key)',
  hour_local       TIMESTAMP COMMENT 'Start of the hour in Budapest local time',
  date_local       DATE      COMMENT 'Budapest calendar date',
  hour_of_day      INT       COMMENT 'Local hour of day, 0-23',
  is_weekend       BOOLEAN   COMMENT 'Saturday or Sunday (local)',
  station_type     STRING    COMMENT 'traffic or background (EEA station classification)',
  avg_no2_ugm3     DOUBLE    COMMENT 'Mean hourly NO2 of the included stations of this type, in ug/m3 (EEA E1a, validated)',
  n_stations       BIGINT    COMMENT 'Number of stations behind the average',
  stations         STRING    COMMENT 'EEA codes of those stations',
  temperature_c    DOUBLE    COMMENT 'Air temperature at 2 m, degrees C (Open-Meteo, one point for central Budapest)',
  precipitation_mm DOUBLE    COMMENT 'Precipitation in the hour, mm (Open-Meteo)',
  wind_speed_kmh   DOUBLE    COMMENT 'Wind speed at 10 m, km/h (Open-Meteo)',
  humidity_pct     BIGINT    COMMENT 'Relative humidity at 2 m, % (Open-Meteo)'
)
COMMENT 'Hourly NO2 in Budapest by station type (traffic vs background) with the weather of the same hour. One row per hour and station type. Station-months with < 75% valid hours are excluded (see station_capture).';

-- COMMAND ----------

INSERT OVERWRITE workspace.airq.hourly_no2_weather
SELECT hour_utc, hour_local, date_local, hour_of_day, is_weekend, station_type,
       avg_no2_ugm3, n_stations, stations, temperature_c, precipitation_mm, wind_speed_kmh, humidity_pct
FROM workspace.airq.hourly_no2_weather_candidate;

-- COMMAND ----------

