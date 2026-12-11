# Databricks notebook source
from pyspark.sql import functions as F, Window
from transforms import flag_no2, to_staged_no2, flag_weather

RAW = "/Volumes/workspace/airq/raw"

raw = (spark.read.parquet(f"{RAW}/eea_no2/")
       .withColumn("source_file", F.col("_metadata.file_path")))
print(f"READ: {raw.count():,} rows from {raw.select('source_file').distinct().count()} files")

# COMMAND ----------

display(raw.groupBy("Samplingpoint").agg(
    F.count("*").alias("rows"),
    F.sum(F.when(F.col("Value") == -9999, 1).otherwise(0)).alias("value_minus_9999"),
    F.sum(F.when(F.col("Validity") < 1, 1).otherwise(0)).alias("not_valid"),
    F.sum(F.when((F.col("Validity") < 1) & (F.col("Value") != -9999), 1).otherwise(0)).alias("not_valid_but_has_value"))
  .orderBy("Samplingpoint"))

# COMMAND ----------

flagged = flag_no2(raw)
display(flagged.groupBy("reject_reason").count().orderBy(F.desc("count")))

# COMMAND ----------

staged = to_staged_no2(flagged)
rejected = flagged.filter("reject_reason IS NOT NULL").drop("copy_rank")

(staged.write.mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable("workspace.airq.no2_staged"))
(rejected.write.mode("overwrite").option("overwriteSchema", "true")
         .saveAsTable("workspace.airq.no2_rejected"))
print(f"STAGED: {staged.count():,} rows kept, {rejected.count():,} rejected")

# COMMAND ----------

total, kept, dropped = raw.count(), staged.count(), rejected.count()
if kept + dropped != total:
    raise ValueError(f"ROWS LOST: {total} read but {kept} kept + {dropped} rejected")
dups = (spark.table("workspace.airq.no2_staged")
        .groupBy("station_code", "hour_utc").count().filter("count > 1").count())
if dups:
    raise ValueError(f"DUPLICATES: {dups} station-hours appear more than once")
print(f"STAGE CHECKS OK: {total:,} = {kept:,} kept + {dropped:,} rejected; one row per station and hour")

# COMMAND ----------

display(spark.table("workspace.airq.no2_staged")
        .groupBy(F.hour(F.from_utc_timestamp("hour_utc", "Europe/Budapest")).alias("local_hour"))
        .agg(F.round(F.avg("no2_ugm3"), 1).alias("avg_no2"))
        .orderBy("local_hour"))

# COMMAND ----------

spark.conf.set("spark.sql.session.timeZone", "UTC")   # make the pipeline's time standard explicit

weather_raw = (spark.read.option("multiLine", True).json(f"{RAW}/weather/")
               .withColumn("source_file", F.col("_metadata.file_path"))
               .withColumn("landed_at", F.col("_metadata.file_modification_time")))

hours = F.arrays_zip("hourly.time", "hourly.temperature_2m", "hourly.precipitation",
                     "hourly.wind_speed_10m", "hourly.relative_humidity_2m")
weather_rows = (weather_raw
    .select("timezone", "source_file", "landed_at", F.explode(hours).alias("h"))
    .select(F.to_timestamp("h.time", "yyyy-MM-dd'T'HH:mm").alias("hour_utc"),
            F.col("h.temperature_2m").alias("temperature_c"),
            F.col("h.precipitation").alias("precipitation_mm"),
            F.col("h.wind_speed_10m").alias("wind_speed_kmh"),
            F.col("h.relative_humidity_2m").alias("humidity_pct"),
            "timezone", "source_file", "landed_at"))
print(f"WEATHER: {weather_rows.count():,} hourly rows from {weather_raw.count()} file(s)")
display(weather_rows.limit(5))

# COMMAND ----------

w_flagged = flag_weather(weather_rows)
display(w_flagged.groupBy("reject_reason").count())

# COMMAND ----------

w_staged = w_flagged.filter("reject_reason IS NULL").drop("reject_reason", "copy_rank", "timezone")
w_rejected = w_flagged.filter("reject_reason IS NOT NULL").drop("copy_rank")
(w_staged.write.mode("overwrite").option("overwriteSchema", "true")
         .saveAsTable("workspace.airq.weather_staged"))
(w_rejected.write.mode("overwrite").option("overwriteSchema", "true")
           .saveAsTable("workspace.airq.weather_rejected"))

total, kept, dropped = weather_rows.count(), w_staged.count(), w_rejected.count()
if kept + dropped != total:
    raise ValueError(f"ROWS LOST: {total} read but {kept} kept + {dropped} rejected")

first, last = w_staged.agg(F.min("hour_utc"), F.max("hour_utc")).first()
expected = int((last - first).total_seconds() // 3600) + 1
if kept != expected:
    print(f"WARNING: {expected - kept} hours missing between {first} and {last}")
print(f"WEATHER STAGED: {kept:,} hours from {first} to {last}, {dropped} rejected")