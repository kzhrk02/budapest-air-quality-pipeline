# Databricks notebook source
from pyspark.sql import functions as F
from transforms import TZ, station_capture

MONTHS = ["2025-01", "2025-02"]   # processing period, Budapest calendar months
MIN_CAPTURE_PCT = 75              # EEA convention: data capture below 75% is not valid

no2 = (spark.table("workspace.airq.no2_staged")
       .withColumn("month_local", F.date_format(F.from_utc_timestamp("hour_utc", TZ), "yyyy-MM"))
       .filter(F.col("month_local").isin(MONTHS)))
weather = spark.table("workspace.airq.weather_staged")
stations = spark.table("workspace.airq.stations_ref")

# COMMAND ----------

# Every station that delivered anything (kept or rejected), times every month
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

(curated.write.mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable("workspace.airq.hourly_no2_weather_candidate"))
print(f"CANDIDATE WRITTEN: {spark.table('workspace.airq.hourly_no2_weather_candidate').count():,} rows")