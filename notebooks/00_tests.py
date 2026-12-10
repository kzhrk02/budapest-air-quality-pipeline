# Databricks notebook source
# MAGIC %load_ext autoreload
# MAGIC %autoreload 2
# MAGIC from datetime import datetime
# MAGIC from pyspark.sql import functions as F
# MAGIC from pyspark.testing import assertDataFrameEqual
# MAGIC from transforms import flag_no2, to_staged_no2, station_capture, quality_checks

# COMMAND ----------

SP = "HU/SPO-HU0001A_00008_100"
RAW_SCHEMA = "Samplingpoint string, Start timestamp, Value double, Validity int, Unit string, AggType string, delivery string"


def test_flag_no2_rules():
    raw = spark.createDataFrame([
        (SP, datetime(2025, 1, 1, 0), 20.0,    1,  "ug.m-3", "hour", "2025-01-01_2025-02-27"),  # valid
        (SP, datetime(2025, 1, 1, 1), -9999.0, -1, "ug.m-3", "hour", "2025-01-01_2025-02-27"),  # no measurement
        (SP, datetime(2025, 1, 1, 2), 45.2,    -1, "ug.m-3", "hour", "2025-01-01_2025-02-27"),  # plausible but flagged invalid
        (SP, datetime(2025, 1, 1, 3), 20.0,    1,  "mg.m-3", "hour", "2025-01-01_2025-02-27"),  # wrong unit
        (SP, datetime(2025, 1, 1, 4), 30.0,    1,  "ug.m-3", "hour", "2025-01-01_2025-02-27"),  # older copy
        (SP, datetime(2025, 1, 1, 4), 31.0,    1,  "ug.m-3", "hour", "2025-02-28_2025-02-28"),  # newer copy wins
    ], RAW_SCHEMA)
    expected = spark.createDataFrame([
        (datetime(2025, 1, 1, 0), 20.0, None),
        (datetime(2025, 1, 1, 1), -9999.0, "missing value (-9999)"),
        (datetime(2025, 1, 1, 2), 45.2, "not valid according to provider"),
        (datetime(2025, 1, 1, 3), 20.0, "unexpected unit or aggregation"),
        (datetime(2025, 1, 1, 4), 30.0, "duplicate: older delivery"),
        (datetime(2025, 1, 1, 4), 31.0, None),
    ], "Start timestamp, Value double, reject_reason string")
    assertDataFrameEqual(flag_no2(raw).select("Start", "Value", "reject_reason"), expected)


def test_staged_no2_is_utc_with_station_code():
    raw = spark.createDataFrame([(SP, datetime(2025, 1, 1, 0), 20.0, 1, "ug.m-3", "hour", "d")], RAW_SCHEMA)
    staged = to_staged_no2(flag_no2(raw.withColumn("source_file", F.lit("f"))))
    got = [tuple(r) for r in staged.select("station_code", "hour_utc", "no2_ugm3").collect()]
    assert got == [("HU0001A", datetime(2024, 12, 31, 23), 20.0)], got


def test_capture_shows_a_month_without_data():
    no2 = spark.createDataFrame([("HU0001A", datetime(2025, 1, 15, 10), 20.0)],
                                "station_code string, hour_utc timestamp, no2_ugm3 double")
    rejected = spark.createDataFrame([("HU/SPO-HU0002A_00008_100",)], "Samplingpoint string")  # only bad rows
    stations = spark.createDataFrame([("HU0001A", "traffic"), ("HU0002A", "background")],
                                     "station_code string, station_type string")
    got = {r.station_code: (r.valid_hours, r.capture_pct, r.included)
           for r in station_capture(no2, rejected, stations, ["2025-01"], 75).collect()}
    assert got == {"HU0001A": (1, 0.1, False), "HU0002A": (0, 0.0, False)}, got


CURATED_SCHEMA = ("hour_utc timestamp, hour_local timestamp, station_type string, avg_no2_ugm3 double, "
                  "temperature_c double, precipitation_mm double, wind_speed_kmh double")
# CAPTURE = None


def test_quality_checks_find_problems():
    curated = spark.createDataFrame([
        (datetime(2025, 1, 1, 10), datetime(2025, 1, 1, 11), "traffic", 40.0, 1.0, 0.0, 3.0),
        (datetime(2025, 1, 1, 10), datetime(2025, 1, 1, 11), "background", 20.0, None, 0.0, 3.0),  # no weather
    ], CURATED_SCHEMA)
    capture = spark.createDataFrame([("HU0001A", "2025-01", True)],
                                    "station_code string, month_local string, included boolean")
    jan = {n: (obs, ok) for n, sev, obs, ok in quality_checks(curated, capture, ["2025-01"])}
    assert jan["every_hour_has_weather"] == (1, False), jan
    assert jan["unique_hour_and_type"] == (0, True), jan
    assert jan["both_types_every_month"] == (0, True), jan
    jan_feb = {n: (obs, ok) for n, sev, obs, ok in quality_checks(curated, capture, ["2025-01", "2025-02"])}
    assert jan_feb["both_types_every_month"] == (1, False), jan_feb   # February has no data


for test in [test_flag_no2_rules, test_staged_no2_is_utc_with_station_code,
             test_capture_shows_a_month_without_data, test_quality_checks_find_problems]:
    test()
    print(f"PASSED: {test.__name__}")
print("ALL TESTS PASSED")

# COMMAND ----------



# COMMAND ----------

