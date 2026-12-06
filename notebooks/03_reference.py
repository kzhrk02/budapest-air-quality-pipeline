# Databricks notebook source
from pyspark.sql import functions as F

RAW = "/Volumes/workspace/airq/raw"
OUR_STATIONS = ["HU0022A", "HU0036A", "HU0041A", "HU0042A", "HU0045A"]

# Use the line that matches what you downloaded:
st = spark.read.parquet(f"{RAW}/stations/")                          # Zenodo (.parquet)
# st = spark.read.option("header", True).csv(f"{RAW}/stations/")     # EEA (.csv)

st.printSchema()
code_col = [c for c in st.columns if "eoi" in c.lower()][0]
print(f"Station code column: {code_col}")
display(st.filter(F.col(f"`{code_col}`").isin(OUR_STATIONS)))

# COMMAND ----------

stations = (st
    .filter(F.col("Countrycode") == "HU")
    .select(F.col(f"`{code_col}`").alias("station_code"),
            F.col("`Station.Type`").alias("station_type"),
            F.col("`Station.Area`").alias("station_area"),
            F.col("Latitude").alias("latitude"),
            F.col("Longitude").alias("longitude"),
            F.col("source").alias("reference_source")))
print(f"STATIONS: {stations.count()} Hungarian stations in the reference data")

# COMMAND ----------

no2_codes = spark.table("workspace.airq.no2_staged").select("station_code").distinct()

problems = []
missing = [r.station_code for r in no2_codes.join(stations, "station_code", "left_anti").collect()]
if missing:
    problems.append(f"NO2 stations without metadata: {missing}")
dups = stations.groupBy("station_code").count().filter("count > 1").count()
if dups:
    problems.append(f"{dups} station codes appear more than once in the reference data")
unknown = (stations.join(no2_codes, "station_code")
           .filter(~F.col("station_type").isin("traffic", "background", "industrial")).count())
if unknown:
    problems.append(f"{unknown} of our stations have an unknown station type")
if problems:
    raise ValueError("REFERENCE CHECK FAILED: " + " | ".join(problems))

(stations.write.mode("overwrite").option("overwriteSchema", "true")
         .saveAsTable("workspace.airq.stations_ref"))
print(f"REFERENCE CHECK OK: all {no2_codes.count()} NO2 stations have exactly one known type")

# COMMAND ----------

no2 = (spark.table("workspace.airq.no2_staged")
       .withColumn("month_local", F.date_format(F.from_utc_timestamp("hour_utc", "Europe/Budapest"), "yyyy-MM")))
capture = (no2.groupBy("station_code", "month_local").agg(F.count("*").alias("valid_hours"))
    .withColumn("hours_in_month",
                F.dayofmonth(F.last_day(F.to_date(F.concat("month_local", F.lit("-01"))))) * 24)
    .withColumn("capture_pct", F.round(100 * F.col("valid_hours") / F.col("hours_in_month"), 1))
    .join(spark.table("workspace.airq.stations_ref").select("station_code", "station_type"), "station_code")
    .orderBy("station_type", "station_code", "month_local"))
display(capture)

# COMMAND ----------

