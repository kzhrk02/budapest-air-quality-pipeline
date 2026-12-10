# Databricks notebook source
import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F
from transforms import TZ, station_capture

MONTHS = ["2025-01", "2025-02"]   # processing period, Budapest calendar months
MIN_CAPTURE_PCT = 75              # EEA convention: data capture below 75% is not valid
# TZ = "Europe/Budapest"

no2 = (spark.table("workspace.airq.no2_staged")
       .withColumn("month_local", F.date_format(F.from_utc_timestamp("hour_utc", TZ), "yyyy-MM"))
       .filter(F.col("month_local").isin(MONTHS)))
weather = spark.table("workspace.airq.weather_staged")
stations = spark.table("workspace.airq.stations_ref")

# COMMAND ----------

# Every station that delivered anything (kept or rejected), times every month
# delivered = (spark.table("workspace.airq.no2_staged").select("station_code")
#     .union(spark.table("workspace.airq.no2_rejected")
#            .select(F.regexp_extract("Samplingpoint", r"SPO-(HU\d{4}[A-Z])_", 1).alias("station_code")))
#     .distinct())
# grid = delivered.crossJoin(spark.createDataFrame([(m,) for m in MONTHS], "month_local string"))

# valid = no2.groupBy("station_code", "month_local").agg(F.count("*").alias("valid_hours"))
# capture = (grid.join(valid, ["station_code", "month_local"], "left").fillna(0, ["valid_hours"])
#     .withColumn("hours_in_month",
#                 F.dayofmonth(F.last_day(F.to_date(F.concat("month_local", F.lit("-01"))))) * 24)
#     .withColumn("capture_pct", F.round(100 * F.col("valid_hours") / F.col("hours_in_month"), 1))
#     .withColumn("included", F.col("capture_pct") >= MIN_CAPTURE_PCT)
#     .join(stations.select("station_code", "station_type"), "station_code", "left"))
capture = station_capture(spark.table("workspace.airq.no2_staged"),
                          spark.table("workspace.airq.no2_rejected"),
                          stations, MONTHS, MIN_CAPTURE_PCT)

capture.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.airq.station_capture")
for r in capture.filter("NOT included").orderBy("station_code", "month_local").collect():
    print(f"WARNING: {r.station_code} ({r.station_type}) excluded for {r.month_local}: "
          f"{r.capture_pct}% valid hours < {MIN_CAPTURE_PCT}%")
display(capture.orderBy("station_type", "station_code", "month_local"))

# COMMAND ----------

included = capture.filter("included").select("station_code", "month_local", "station_type")

hourly = (no2.join(included, ["station_code", "month_local"])          # inner join = only included station-months
    .groupBy("hour_utc", "station_type")
    .agg(F.round(F.avg("no2_ugm3"), 1).alias("avg_no2_ugm3"),
         F.count("*").alias("n_stations"),
         F.concat_ws(",", F.sort_array(F.collect_list("station_code"))).alias("stations")))

curated = (hourly
    .join(weather.select("hour_utc", "temperature_c", "precipitation_mm", "wind_speed_kmh", "humidity_pct"),
          "hour_utc", "left")
    .withColumn("hour_local", F.from_utc_timestamp("hour_utc", TZ))
    .withColumn("date_local", F.to_date("hour_local"))
    .withColumn("hour_of_day", F.hour("hour_local"))
    .withColumn("is_weekend", F.dayofweek("date_local").isin(1, 7)))
print(f"CURATED CANDIDATE: {curated.count():,} rows (hour x station type)")
display(curated.orderBy("hour_utc", "station_type").limit(10))

# COMMAND ----------

# run_id = uuid.uuid4().hex[:8]
# checks = []   # (check name, severity, observed value, passed?)

# rows, keys = curated.count(), curated.select("hour_utc", "station_type").distinct().count()
# checks.append(("unique_hour_and_type", "error", rows - keys, rows == keys))

# no_weather = curated.filter("temperature_c IS NULL OR precipitation_mm IS NULL OR wind_speed_kmh IS NULL").count()
# checks.append(("every_hour_has_weather", "error", no_weather, no_weather == 0))

# types = (curated.withColumn("m", F.date_format("hour_local", "yyyy-MM"))
#          .groupBy("m").agg(F.countDistinct("station_type").alias("t")))
# missing_type = types.filter("t < 2").count() + (len(MONTHS) - types.count())
# checks.append(("both_types_every_month", "error", missing_type, missing_type == 0))

# out_of_range = curated.filter("avg_no2_ugm3 < 0 OR avg_no2_ugm3 > 1000").count()
# checks.append(("no2_in_range", "error", out_of_range, out_of_range == 0))

# excluded = capture.filter("NOT included").count()
# checks.append(("station_months_excluded", "warning", excluded, excluded == 0))

# log = spark.createDataFrame(
#     [(run_id, datetime.now(timezone.utc), n, sev, int(obs), ok) for n, sev, obs, ok in checks],
#     "run_id string, checked_at timestamp, check_name string, severity string, observed long, passed boolean")
# log.write.mode("append").saveAsTable("workspace.airq.quality_log")

# for n, sev, obs, ok in checks:
#     print(f"{'OK' if ok else sev.upper():8} {n}: {obs}")
# failed = [n for n, sev, obs, ok in checks if sev == "error" and not ok]
# if failed:
#     raise ValueError(f"QUALITY GATE FAILED (run {run_id}): {failed}")
# print(f"QUALITY GATE PASSED (run {run_id})")

# COMMAND ----------

# spark.sql("""
# CREATE TABLE IF NOT EXISTS workspace.airq.hourly_no2_weather (
#   hour_utc         TIMESTAMP COMMENT 'Start of the hour in UTC (join key)',
#   hour_local       TIMESTAMP COMMENT 'Start of the hour in Budapest local time',
#   date_local       DATE      COMMENT 'Budapest calendar date',
#   hour_of_day      INT       COMMENT 'Local hour of day, 0-23',
#   is_weekend       BOOLEAN   COMMENT 'Saturday or Sunday (local)',
#   station_type     STRING    COMMENT 'traffic or background (EEA station classification)',
#   avg_no2_ugm3     DOUBLE    COMMENT 'Mean hourly NO2 of the included stations of this type, in ug/m3 (EEA E1a, validated)',
#   n_stations       BIGINT    COMMENT 'Number of stations behind the average',
#   stations         STRING    COMMENT 'EEA codes of those stations',
#   temperature_c    DOUBLE    COMMENT 'Air temperature at 2 m, degrees C (Open-Meteo, one point for central Budapest)',
#   precipitation_mm DOUBLE    COMMENT 'Precipitation in the hour, mm (Open-Meteo)',
#   wind_speed_kmh   DOUBLE    COMMENT 'Wind speed at 10 m, km/h (Open-Meteo)',
#   humidity_pct     BIGINT    COMMENT 'Relative humidity at 2 m, % (Open-Meteo)'
# )
# COMMENT 'Hourly NO2 in Budapest by station type (traffic vs background) with the weather of the same hour. One row per hour and station type. Station-months with < 75% valid hours are excluded (see station_capture).'
# """)

# curated.createOrReplaceTempView("curated_candidate")
# spark.sql("""
# INSERT OVERWRITE workspace.airq.hourly_no2_weather
# SELECT hour_utc, hour_local, date_local, hour_of_day, is_weekend, station_type,
#        avg_no2_ugm3, n_stations, stations, temperature_c, precipitation_mm, wind_speed_kmh, humidity_pct
# FROM curated_candidate
# """)
# print(f"PUBLISHED: {spark.table('workspace.airq.hourly_no2_weather').count():,} rows in workspace.airq.hourly_no2_weather")

# COMMAND ----------

# %sql
# SELECT station_type,
#        CASE WHEN wind_speed_kmh < 5  THEN '1 calm (<5 km/h)'
#             WHEN wind_speed_kmh < 15 THEN '2 light (5-15 km/h)'
#             ELSE '3 windy (15+ km/h)' END AS wind,
#        COUNT(*)                       AS hours,
#        ROUND(AVG(avg_no2_ugm3), 1)    AS avg_no2_ugm3
# FROM workspace.airq.hourly_no2_weather
# GROUP BY ALL
# ORDER BY station_type, wind;

# COMMAND ----------

(curated.write.mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable("workspace.airq.hourly_no2_weather_candidate"))
print(f"CANDIDATE WRITTEN: {spark.table('workspace.airq.hourly_no2_weather_candidate').count():,} rows")

# COMMAND ----------

