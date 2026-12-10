# Data product: `workspace.airq.hourly_no2_weather`

Hourly NO₂ in Budapest by station type (traffic vs background), with the weather of the same hour.

| Property | Value |
| --- | --- |
| Table | `workspace.airq.hourly_no2_weather` (Delta, Unity Catalog) |
| Grain | One row per hour (`hour_utc`) and station type |
| Period | January–February 2025 (2,708 rows) |
| Sources | EEA NO₂ (E1a, validated), Open-Meteo historical weather, EEA station metadata (Zenodo copy) |
| Produced by | Lakeflow Job `airq_pipeline`, task `publish` |
| Update frequency | Monthly batch, on demand: run the job after a new month's EEA files are uploaded |
| Owner | m4okhi@inf.elte.hu |
| Access | SQL (SQL editor, notebooks); read access is granted with Unity Catalog permissions on the table |

The table and every column carry comments in Unity Catalog (Catalog → `workspace` → `airq` → `hourly_no2_weather` → Overview), and the Lineage tab shows the upstream tables.

---

## Schema

| Column | Type | Meaning |
| --- | --- | --- |
| `hour_utc` | TIMESTAMP | Start of the hour in UTC; join key between NO₂ and weather |
| `hour_local` | TIMESTAMP | Start of the hour in Budapest local time |
| `date_local` | DATE | Budapest calendar date |
| `hour_of_day` | INT | Local hour of day, 0–23 |
| `is_weekend` | BOOLEAN | Saturday or Sunday (local) |
| `station_type` | STRING | `traffic` or `background` (EEA station classification) |
| `avg_no2_ugm3` | DOUBLE | Mean hourly NO₂ of the included stations of this type, µg/m³ |
| `n_stations` | BIGINT | Number of stations behind the average |
| `stations` | STRING | EEA codes of those stations, comma-separated |
| `temperature_c` | DOUBLE | Air temperature at 2 m, °C (Open-Meteo, one point for central Budapest) |
| `precipitation_mm` | DOUBLE | Precipitation in the hour, mm |
| `wind_speed_kmh` | DOUBLE | Wind speed at 10 m, km/h |
| `humidity_pct` | BIGINT | Relative humidity at 2 m, % |

**Which stations are used:** a station-month is included only if at least 75% of its hours have a valid measurement (EEA convention). The decision for every station and month is stored in `workspace.airq.station_capture`.

| Station | Type | Jan 2025 | Feb 2025 | Used |
| --- | --- | --- | --- | --- |
| HU0022A | background (suburban) | 99.1% | 94.6% | yes |
| HU0036A | background (suburban) | 90.9% | 89.3% | yes |
| HU0042A | background (urban) | 99.3% | 99.1% | yes |
| HU0041A | traffic (urban) | 97.2% | 84.7% | yes |
| HU0045A | traffic (urban) | 0.0% | 49.7% | no |

---

## Quality checks

Checks run at four points. **Errors** stop the pipeline; **warnings** are printed and logged but let it continue. Rejected rows are never deleted: they go to a quarantine table with a reason.

### 1. At ingestion (`01_ingest`)

| Check | Severity | Why |
| --- | --- | --- |
| Weather response is in GMT | error (nothing saved) | Every timestamp in the pipeline must be UTC |
| Every source folder contains files | error | An empty input must not look like a successful run |

### 2. Row rules in staging (`02_stage`, functions in `transforms.py`)

The first broken rule is recorded as `reject_reason`; the row goes to the quarantine table.

| Rule (NO₂) | Reason in `no2_rejected` |
| --- | --- |
| Same station-hour in an older delivery | `duplicate: older delivery` |
| Value missing or -9999 | `missing value (-9999)` |
| Provider marked it invalid (Validity < 1) | `not valid according to provider` |
| Unit not `ug.m-3` or aggregation not `hour` | `unexpected unit or aggregation` |
| Value < 0 | `negative concentration` |
| Value > 1000 µg/m³ | `implausibly high value` |

| Rule (weather) | Reason in `weather_rejected` |
| --- | --- |
| Same hour in an older file | `duplicate: older delivery` |
| Time zone not GMT | `not in GMT` |
| Time cannot be parsed | `unparseable time` |
| Temperature, precipitation or wind missing | `missing weather value` |
| Temperature outside −40 to 45 °C | `implausible temperature` |
| Precipitation or wind speed negative | `negative precipitation` / `negative wind speed` |

Step checks: rows read = rows kept + rows rejected (error); one row per station and hour (error); no gaps in the weather hours (warning).

### 3. Reference data (`03_reference`)

| Check | Severity | Why |
| --- | --- | --- |
| Every NO₂ station has metadata | error | A missing station would silently drop out of the averages |
| Station codes are unique | error | A duplicate would double that station's rows in the join |
| Station type is traffic, background or industrial | error | An unknown value would create a meaningless group |

### 4. Audit before publishing (`05_audit`)

The audit runs on `hourly_no2_weather_candidate`. Every result is appended to `workspace.airq.quality_log` (run id, time, check, severity, observed value, passed). If any error check fails, the `publish` task is skipped and the data product keeps its last version.

| Check | Severity | Passes when |
| --- | --- | --- |
| `unique_hour_and_type` | error | Exactly one row per hour and station type |
| `every_hour_has_weather` | error | No row has missing temperature, precipitation or wind |
| `both_types_every_month` | error | Every month in `MONTHS` has traffic and background rows |
| `no2_in_range` | error | Every average is between 0 and 1000 µg/m³ |
| `station_months_excluded` | warning | No station-month was excluded by the 75% rule |

---

## Example queries

**Average NO₂ by wind speed and station type**

```sql
SELECT station_type,
       CASE WHEN wind_speed_kmh < 5  THEN '1 calm (<5 km/h)'
            WHEN wind_speed_kmh < 15 THEN '2 light (5-15 km/h)'
            ELSE '3 windy (15+ km/h)' END AS wind,
       COUNT(*)                    AS hours,
       ROUND(AVG(avg_no2_ugm3), 1) AS avg_no2_ugm3
FROM workspace.airq.hourly_no2_weather
GROUP BY ALL
ORDER BY station_type, wind;
```

**Daily profile: average NO₂ by local hour**

```sql
SELECT hour_of_day, station_type, ROUND(AVG(avg_no2_ugm3), 1) AS avg_no2_ugm3
FROM workspace.airq.hourly_no2_weather
GROUP BY ALL
ORDER BY hour_of_day, station_type;
```

**Weekdays vs weekends**

```sql
SELECT station_type, is_weekend, COUNT(*) AS hours, ROUND(AVG(avg_no2_ugm3), 1) AS avg_no2_ugm3
FROM workspace.airq.hourly_no2_weather
GROUP BY ALL
ORDER BY station_type, is_weekend;
```

**Run summary from the quality log**

```sql
SELECT run_id,
       MIN(checked_at) AS checked_at,
       NOT MAX(severity = 'error' AND NOT passed) AS gate_passed,
       concat_ws(', ', collect_list(CASE WHEN severity = 'error'   AND NOT passed THEN check_name END)) AS errors,
       concat_ws(', ', collect_list(CASE WHEN severity = 'warning' AND NOT passed THEN check_name END)) AS warnings
FROM workspace.airq.quality_log
GROUP BY run_id
ORDER BY checked_at;
```

---

## Known limitations

- EEA hourly timestamps are assumed to be UTC+1 (not stated in the EEA Parquet documentation; consistent with rush-hour peaks at local 7–8 and 18–19).
- One weather point represents the whole city.
- The traffic average comes from one station (HU0041A) in this period.
- Two winter months only; about 90 windy hours per station type.
- The results show correlation, not causation: calm hours may also be night-time or colder hours.
