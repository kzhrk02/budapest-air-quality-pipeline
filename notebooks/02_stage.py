# Databricks notebook source
from pyspark.sql import functions as F, Window
from transforms import flag_no2, to_staged_no2, flag_weather

RAW = "/Volumes/workspace/airq/raw"
# EEA_UTC_OFFSET_HOURS = 1   # ASSUMPTION: EEA hourly timestamps are UTC+1 (checked in cell 6)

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

# # If the same station-hour arrives in two deliveries, the newest delivery wins
# latest_first = Window.partitionBy("Samplingpoint", "Start").orderBy(F.col("delivery").desc())
# deduped = raw.withColumn("copy_rank", F.row_number().over(latest_first))

# reject_reason = (
#     F.when(F.col("copy_rank") > 1, "duplicate: older delivery")
#      .when(F.col("Value").isNull() | (F.col("Value") == -9999), "missing value (-9999)")
#      .when(F.col("Validity") < 1, "not valid according to provider")
#      .when((F.col("Unit") != "ug.m-3") | (F.col("AggType") != "hour"), "unexpected unit or aggregation")
#      .when(F.col("Value") < 0, "negative concentration")
#      .when(F.col("Value") > 1000, "implausibly high value")
# )
# flagged = deduped.withColumn("reject_reason", reject_reason)   # NULL = passed every rule
# display(flagged.groupBy("reject_reason").count().orderBy(F.desc("count")))

# COMMAND ----------

# staged = (flagged.filter("reject_reason IS NULL")
#           .select(
#               F.regexp_extract("Samplingpoint", r"SPO-(HU\d{4}[A-Z])_", 1).alias("station_code"),
#               F.col("Samplingpoint").alias("sampling_point"),
#               F.expr(f"Start - INTERVAL {EEA_UTC_OFFSET_HOURS} HOURS").alias("hour_utc"),
#               F.col("Value").cast("double").alias("no2_ugm3"),
#               F.col("Validity").alias("validity"),
#               "delivery", "source_file"))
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

# latest_first = Window.partitionBy("hour_utc").orderBy(F.col("landed_at").desc())
# w_flagged = (weather_rows
#     .withColumn("copy_rank", F.row_number().over(latest_first))
#     .withColumn("reject_reason",
#         F.when(F.col("copy_rank") > 1, "duplicate: older delivery")
#          .when(F.col("timezone") != "GMT", "not in GMT")
#          .when(F.col("hour_utc").isNull(), "unparseable time")
#          .when(F.col("temperature_c").isNull() | F.col("precipitation_mm").isNull()
#                | F.col("wind_speed_kmh").isNull(), "missing weather value")
#          .when(~F.col("temperature_c").between(-40, 45), "implausible temperature")
#          .when(F.col("precipitation_mm") < 0, "negative precipitation")
#          .when(F.col("wind_speed_kmh") < 0, "negative wind speed")))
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