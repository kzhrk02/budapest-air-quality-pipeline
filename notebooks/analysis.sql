-- Databricks notebook source
-- MAGIC %md
-- MAGIC ## 1. Average NO₂ by wind speed and station type

-- COMMAND ----------

SELECT station_type,
       CASE WHEN wind_speed_kmh < 5  THEN '1 calm (<5 km/h)'
            WHEN wind_speed_kmh < 15 THEN '2 light (5-15 km/h)'
            ELSE '3 windy (15+ km/h)' END AS wind,
       COUNT(*)                    AS hours,
       ROUND(AVG(avg_no2_ugm3), 1) AS avg_no2_ugm3
FROM workspace.airq.hourly_no2_weather
GROUP BY ALL
ORDER BY station_type, wind;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Daily profile: average NO₂ by local hour

-- COMMAND ----------

SELECT hour_of_day, station_type, ROUND(AVG(avg_no2_ugm3), 1) AS avg_no2_ugm3
FROM workspace.airq.hourly_no2_weather
GROUP BY ALL
ORDER BY hour_of_day, station_type;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Weekdays vs weekends

-- COMMAND ----------

SELECT station_type, is_weekend, COUNT(*) AS hours, ROUND(AVG(avg_no2_ugm3), 1) AS avg_no2_ugm3
FROM workspace.airq.hourly_no2_weather
GROUP BY ALL
ORDER BY station_type, is_weekend;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Run summary from the quality log

-- COMMAND ----------

SELECT run_id,
       MIN(checked_at) AS checked_at,
       NOT MAX(severity = 'error' AND NOT passed) AS gate_passed,
       concat_ws(', ', collect_list(CASE WHEN severity = 'error'   AND NOT passed THEN check_name END)) AS errors,
       concat_ws(', ', collect_list(CASE WHEN severity = 'warning' AND NOT passed THEN check_name END)) AS warnings
FROM workspace.airq.quality_log
GROUP BY run_id
ORDER BY checked_at;

-- COMMAND ----------

