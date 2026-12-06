# Databricks notebook source
spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.airq")
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.airq.raw")
print("READY: schema workspace.airq, volume /Volumes/workspace/airq/raw")

# COMMAND ----------

import os
import json
import urllib.request

RAW = "/Volumes/workspace/airq/raw"
LAT, LON = 47.4979, 19.0402   # central Budapest: one weather point for the whole city
WEATHER_API = ("https://archive-api.open-meteo.com/v1/archive"
               f"?latitude={LAT}&longitude={LON}&timezone=GMT"
               "&hourly=temperature_2m,precipitation,wind_speed_10m,relative_humidity_2m")


def land_weather(start, end):
    """Save the API response for one period unchanged in the raw volume. Never overwrite a landed file."""
    target = f"{RAW}/weather/budapest_hourly_{start}_{end}.json"
    if os.path.exists(target):
        print(f"SKIPPED: {target} has already landed")
        return
    with urllib.request.urlopen(f"{WEATHER_API}&start_date={start}&end_date={end}", timeout=60) as response:
        body = response.read()
    reply = json.loads(body)
    if reply.get("timezone") != "GMT":          # contract check before anything is saved
        raise ValueError(f"Expected GMT timestamps, got {reply.get('timezone')}")
    os.makedirs(os.path.dirname(target), exist_ok=True)
    with open(target, "wb") as f:
        f.write(body)                           # the original bytes, not the parsed dict
    print(f"LANDED: {target} ({len(body):,} bytes)")


land_weather("2025-01-01", "2025-02-28")

# COMMAND ----------

for folder, suffix in [(f"{RAW}/eea_no2", ".parquet"), (f"{RAW}/weather", ".json")]:
    files = [os.path.join(d, f) for d, _, fs in os.walk(folder) for f in fs if f.endswith(suffix)]
    if not files:
        raise FileNotFoundError(f"No {suffix} files under {folder}")
    print(f"INPUT OK: {len(files)} {suffix} file(s) under {folder}")

# COMMAND ----------

from pyspark.sql import functions as F

no2 = (spark.read.parquet(f"{RAW}/eea_no2/")
       .withColumn("source_file", F.col("_metadata.file_path")))
no2.printSchema()
print(f"{no2.count():,} rows")
display(no2.groupBy("Samplingpoint").agg(
    F.count("*").alias("rows"), F.min("Start").alias("first"), F.max("Start").alias("last"),
    F.min("Value").alias("min_value"), F.max("Value").alias("max_value")))
display(no2.groupBy("Validity", "Verification").count().orderBy("Validity"))
display(no2.orderBy("Samplingpoint", "Start").limit(5))

# COMMAND ----------

land_weather("2024-12-31", "2024-12-31")

# COMMAND ----------

