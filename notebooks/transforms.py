"""Rules and transformations of the Budapest NO2 pipeline.

Every function takes DataFrames and returns a DataFrame or a list,
so it can be tested with a few hand-made rows (see 00_tests).
"""
from pyspark.sql import DataFrame, Window, functions as F

TZ = "Europe/Budapest"
EEA_UTC_OFFSET_HOURS = 1   # ASSUMPTION: EEA hourly timestamps are UTC+1
STATION_CODE_PATTERN = r"SPO-(HU\d{4}[A-Z])_"


def flag_no2(raw: DataFrame) -> DataFrame:
    """Add reject_reason (NULL = valid). For a repeated station-hour the newest delivery wins."""
    latest_first = Window.partitionBy("Samplingpoint", "Start").orderBy(F.col("delivery").desc())
    reason = (
        F.when(F.col("copy_rank") > 1, "duplicate: older delivery")
         .when(F.col("Value").isNull() | (F.col("Value") == -9999), "missing value (-9999)")
         .when(F.col("Validity") < 1, "not valid according to provider")
         .when((F.col("Unit") != "ug.m-3") | (F.col("AggType") != "hour"), "unexpected unit or aggregation")
         .when(F.col("Value") < 0, "negative concentration")
         .when(F.col("Value") > 1000, "implausibly high value")
    )
    return (raw.withColumn("copy_rank", F.row_number().over(latest_first))
               .withColumn("reject_reason", reason))


def to_staged_no2(flagged: DataFrame) -> DataFrame:
    """Valid rows only, with station code, UTC hour and a double value."""
    return (flagged.filter("reject_reason IS NULL")
            .select(F.regexp_extract("Samplingpoint", STATION_CODE_PATTERN, 1).alias("station_code"),
                    F.col("Samplingpoint").alias("sampling_point"),
                    F.expr(f"Start - INTERVAL {EEA_UTC_OFFSET_HOURS} HOURS").alias("hour_utc"),
                    F.col("Value").cast("double").alias("no2_ugm3"),
                    F.col("Validity").alias("validity"),
                    "delivery", "source_file"))


def flag_weather(rows: DataFrame) -> DataFrame:
    """Add reject_reason (NULL = valid). For a repeated hour the latest landed file wins."""
    latest_first = Window.partitionBy("hour_utc").orderBy(F.col("landed_at").desc())
    reason = (
        F.when(F.col("copy_rank") > 1, "duplicate: older delivery")
         .when(F.col("timezone") != "GMT", "not in GMT")
         .when(F.col("hour_utc").isNull(), "unparseable time")
         .when(F.col("temperature_c").isNull() | F.col("precipitation_mm").isNull()
               | F.col("wind_speed_kmh").isNull(), "missing weather value")
         .when(~F.col("temperature_c").between(-40, 45), "implausible temperature")
         .when(F.col("precipitation_mm") < 0, "negative precipitation")
         .when(F.col("wind_speed_kmh") < 0, "negative wind speed")
    )
    return (rows.withColumn("copy_rank", F.row_number().over(latest_first))
                .withColumn("reject_reason", reason))


def add_month_local(df: DataFrame, ts_col: str = "hour_utc") -> DataFrame:
    """Budapest calendar month of a UTC timestamp, as 'yyyy-MM'."""
    return df.withColumn("month_local", F.date_format(F.from_utc_timestamp(ts_col, TZ), "yyyy-MM"))


def station_capture(no2_staged: DataFrame, no2_rejected: DataFrame, stations: DataFrame,
                    months: list, min_pct: float) -> DataFrame:
    """Valid-hour share per delivered station and month; months without data appear as 0%."""
    spark = no2_staged.sparkSession
    delivered = (no2_staged.select("station_code")
                 .union(no2_rejected.select(
                     F.regexp_extract("Samplingpoint", STATION_CODE_PATTERN, 1).alias("station_code")))
                 .distinct())
    grid = delivered.crossJoin(spark.createDataFrame([(m,) for m in months], "month_local string"))
    valid = (add_month_local(no2_staged).filter(F.col("month_local").isin(months))
             .groupBy("station_code", "month_local").agg(F.count("*").alias("valid_hours")))
    return (grid.join(valid, ["station_code", "month_local"], "left").fillna(0, ["valid_hours"])
            .withColumn("hours_in_month",
                        F.dayofmonth(F.last_day(F.to_date(F.concat("month_local", F.lit("-01"))))) * 24)
            .withColumn("capture_pct", F.round(100 * F.col("valid_hours") / F.col("hours_in_month"), 1))
            .withColumn("included", F.col("capture_pct") >= min_pct)
            .join(stations.select("station_code", "station_type"), "station_code", "left"))


def quality_checks(curated: DataFrame, capture: DataFrame, months: list) -> list:
    """The audit: a list of (check name, severity, observed value, passed?)."""
    rows, keys = curated.count(), curated.select("hour_utc", "station_type").distinct().count()
    no_weather = curated.filter(
        "temperature_c IS NULL OR precipitation_mm IS NULL OR wind_speed_kmh IS NULL").count()
    types = (curated.withColumn("m", F.date_format("hour_local", "yyyy-MM"))
             .groupBy("m").agg(F.countDistinct("station_type").alias("t")))
    missing_type = types.filter("t < 2").count() + (len(months) - types.count())
    out_of_range = curated.filter("avg_no2_ugm3 < 0 OR avg_no2_ugm3 > 1000").count()
    excluded = capture.filter("NOT included").count()
    return [
        ("unique_hour_and_type", "error", rows - keys, rows == keys),
        ("every_hour_has_weather", "error", no_weather, no_weather == 0),
        ("both_types_every_month", "error", missing_type, missing_type == 0),
        ("no2_in_range", "error", out_of_range, out_of_range == 0),
        ("station_months_excluded", "warning", excluded, excluded == 0),
    ]