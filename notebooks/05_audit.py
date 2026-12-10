# Databricks notebook source
import uuid
from datetime import datetime, timezone
from pyspark.sql import functions as F
from transforms import quality_checks

curated = spark.table("workspace.airq.hourly_no2_weather_candidate")
capture = spark.table("workspace.airq.station_capture")
MONTHS = sorted(r.month_local for r in capture.select("month_local").distinct().collect())
print(f"AUDITING: {curated.count():,} candidate rows for months {MONTHS}")

# COMMAND ----------

run_id = uuid.uuid4().hex[:8]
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
checks = quality_checks(curated, capture, MONTHS)
log = spark.createDataFrame(
    [(run_id, datetime.now(timezone.utc), n, sev, int(obs), ok) for n, sev, obs, ok in checks],
    "run_id string, checked_at timestamp, check_name string, severity string, observed long, passed boolean")
log.write.mode("append").saveAsTable("workspace.airq.quality_log")

for n, sev, obs, ok in checks:
    print(f"{'OK' if ok else sev.upper():8} {n}: {obs}")
failed = [n for n, sev, obs, ok in checks if sev == "error" and not ok]
if failed:
    raise ValueError(f"QUALITY GATE FAILED (run {run_id}): {failed}")
print(f"QUALITY GATE PASSED (run {run_id})")

# COMMAND ----------

