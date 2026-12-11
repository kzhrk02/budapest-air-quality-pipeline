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