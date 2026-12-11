# Budapest Air Quality Pipeline

An end-to-end batch data pipeline on **Databricks Free Edition** that combines hourly NO₂ measurements from the European Environment Agency (EEA) with hourly weather from Open-Meteo.

**Analytical question:** How does the weather, especially wind, affect hourly NO₂ levels in Budapest, and does the effect differ between traffic and background stations?

**Result (January–February 2025):** wind clearly lowers NO₂. Background stations average 32.4 µg/m³ in calm hours and 10.8 µg/m³ in windy hours. The traffic station stays 14–18 µg/m³ above background at every wind level.

| Wind | Background (µg/m³) | Traffic (µg/m³) | Hours (background / traffic) |
| --- | --- | --- | --- |
| Calm (< 5 km/h) | 32.4 | 46.3 | 605 / 540 |
| Light (5–15 km/h) | 20.4 | 38.3 | 719 / 662 |
| Windy (15+ km/h) | 10.8 | 25.1 | 92 / 90 |

The data product and its quality checks are documented in [docs/data_product.md](docs/data_product.md).

---

## Data sources

| Source | Content | Format | How it is ingested | Notes |
| --- | --- | --- | --- | --- |
| [EEA Air Quality Download Service](https://eeadmz1-downloads-webapp.azurewebsites.net/) | Hourly NO₂ for 5 Budapest stations, dataset E1a (primary validated) | Parquet (one file per sampling point) | Downloaded in the EEA web app, uploaded unchanged to the raw volume, one folder per delivery | Validated data is published with a delay; the end date of a download is exclusive |
| [Open-Meteo Historical Weather API](https://open-meteo.com/) | Hourly temperature, precipitation, wind speed, humidity for one point in central Budapest (47.4979, 19.0402) | JSON | `land_weather()` in `01_ingest` calls the API and saves the response unchanged | No API key; free for non-commercial use; CC BY 4.0 |
| [Station metadata (Zenodo record 17085064)](https://zenodo.org/records/17085064) | Station type (traffic / background / industrial) and area per EEA station | Parquet (`EEA_stations_meta_table.parquet`) | Uploaded unchanged to the raw volume | Used because the EEA metadata download was unavailable |

**How the sources are combined:** NO₂ and weather are joined on the UTC hour. Station type is attached by the EEA station code (for example `HU0041A`), which is extracted from the sampling-point id.

**Privacy:** all sources are environmental measurements or station descriptions; no personal data is processed.

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    A[EEA Air Quality<br/>NO2, Parquet]
    B[Open-Meteo archive API<br/>weather, JSON]
    C[Station metadata<br/>Zenodo, Parquet]
  end
  subgraph Raw["Raw layer (Unity Catalog volume)"]
    RA[raw/eea_no2/delivery=...]
    RB[raw/weather/*.json]
    RC[raw/stations/source=zenodo]
  end
  subgraph Staged["Staged layer (Delta)"]
    SA[no2_staged<br/>+ no2_rejected]
    SB[weather_staged<br/>+ weather_rejected]
    SC[stations_ref]
  end
  subgraph Curated["Curated layer (Delta)"]
    K[hourly_no2_weather_candidate]
    G{audit<br/>5 checks}
    P[hourly_no2_weather<br/>data product]
  end
  A --> RA --> SA
  B --> RB --> SB
  C --> RC --> SC
  SA & SB & SC --> K --> G -->|all errors pass| P
  P --> Q[Spark SQL queries]
```

| Layer | Location | Purpose |
| --- | --- | --- |
| Raw | Volume `/Volumes/workspace/airq/raw` | Source-faithful copies, never overwritten; one folder per delivery |
| Staged | `workspace.airq.*_staged`, `*_rejected`, `stations_ref` | Typed, deduplicated, validated rows in UTC; rejected rows kept with a reason |
| Curated | `workspace.airq.hourly_no2_weather` | One row per hour and station type with the weather of that hour |

### Main technologies

- **Databricks Free Edition**, serverless compute
- **Unity Catalog**: volume for raw files, managed tables, lineage, table and column comments
- **Delta Lake**: atomic overwrites, table history (`DESCRIBE HISTORY`)
- **PySpark**: staging rules, window deduplication, JSON flattening, aggregation and joins
- **Spark SQL**: publishing and querying the data product
- **Lakeflow Jobs**: orchestration with task dependencies, retries and run history

---

## Repository structure

```text
README.md
airq_pipeline.yml          job definition (exported with "View as code")
docs/
  data_product.md          schema, quality checks, example queries
notebooks/
  transforms.py            rules and transformations as testable functions
  00_tests.py              unit tests on hand-made rows
  01_ingest.py             raw layer: schema, volume, weather landing, input check
  02_stage.py              staged NO2 and weather + quarantine tables
  03_reference.py          station reference table + consistency checks
  04_curate.py             station capture, hourly join, candidate table
  05_audit.py              quality gate, writes quality_log
  06_publish.sql           replaces the data product from the candidate (SQL notebook)
  analysis.sql             example analysis queries and run summary (SQL notebook, not part of the job)
```

---

## Pipeline steps

The job `airq_pipeline` runs the notebooks in this order:

```text
tests → ingest → stage → reference → curate → audit → publish
```

| Task | Notebook | What it does | Retries |
| --- | --- | --- | --- |
| tests | `00_tests` | Tests every rule on hand-made rows; a failure stops the run | none |
| ingest | `01_ingest` | Creates schema and volume, lands weather responses (skips existing files), checks that every source folder has files | 2 (2 min) |
| stage | `02_stage` | Applies named rules, deduplicates (newest delivery wins), converts to UTC, writes staged and rejected tables | none |
| reference | `03_reference` | Builds `stations_ref`; fails if a NO₂ station has no metadata, a duplicate code or an unknown type | none |
| curate | `04_curate` | Computes valid-hour share per station and month, excludes station-months below 75%, aggregates by hour and station type, joins weather, writes the candidate | none |
| audit | `05_audit` | Runs 5 checks on the candidate, appends them to `quality_log`, fails on any error | none |
| publish | `06_publish` | `INSERT OVERWRITE` of the data product from the candidate | 1 (1 min) |

Retries are used only where a failure can be temporary and a rerun is harmless (the API call, the final write). Validation failures are deterministic, so those tasks fail fast.

---

## How to run

### Prerequisites

- A [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace.
- **No credentials or secrets are needed.** Open-Meteo needs no API key; the EEA and Zenodo files are downloaded in a browser.

### One-time setup

1. **Import the code.** In Workspace, create a folder (for example `airq_project/notebooks`) and import all files from `notebooks/`. `transforms.py` must be in the same folder as the notebooks.
2. **Create the schema and volume.** Run the first cell of `01_ingest`:
   ```python
   spark.sql("CREATE SCHEMA IF NOT EXISTS workspace.airq")
   spark.sql("CREATE VOLUME IF NOT EXISTS workspace.airq.raw")
   ```
3. **Download and upload the EEA files.** In the [EEA download web app](https://eeadmz1-downloads-webapp.azurewebsites.net/) choose: country HU, city Budapest, pollutant NO2, dataset *Primary validated data (E1a)*, type *Hourly data*, format *Parquet files*.
   - Download 01.01.2025 – 28.02.2025 and upload the Parquet files to `raw/eea_no2/delivery=2025-01-01_2025-02-28/`.
   - Download 28.02.2025 – 01.03.2025 and upload them to `raw/eea_no2/delivery=2025-02-28_2025-02-28/`.
   - The end date is exclusive, so the first download contains data only up to 27 February 23:00; the second download adds 28 February. Each folder is named after the dates that were requested.
4. **Download and upload the station metadata.** From [Zenodo record 17085064](https://zenodo.org/records/17085064) download `EEA_stations_meta_table.parquet` and upload it to `raw/stations/source=zenodo/`.
5. **Create the job.** In *Jobs & Pipelines → Create → Job*, add the seven notebook tasks from the table above, each depending on the previous one, with serverless compute and the listed retries. `airq_pipeline.yml` contains the full job definition for reference.

The weather is landed by the pipeline itself (`land_weather` in `01_ingest`), so it needs no manual step.

### Run

*Jobs & Pipelines → airq_pipeline → Run now.* The task logs show the main steps:

```text
INPUT OK: 10 .parquet file(s) under /Volumes/workspace/airq/raw/eea_no2
STAGED: 5,680 rows kept, 1,400 rejected
REFERENCE CHECK OK: all 5 NO2 stations have exactly one known type
WARNING: HU0045A (traffic) excluded for 2025-01: 0.0% valid hours < 75%
QUALITY GATE PASSED (run ...)
```

Then query the result in the SQL editor:

```sql
SELECT station_type, COUNT(*) AS hours, ROUND(AVG(avg_no2_ugm3), 1) AS avg_no2_ugm3
FROM workspace.airq.hourly_no2_weather
GROUP BY station_type;
```

### Rerunning and adding a month

- **Reruns are safe.** Raw landing skips existing files, staged tables are rebuilt from the raw layer, and the data product is replaced with `INSERT OVERWRITE`. Running twice gives the same 2,708 rows; only `quality_log` grows, by design.
- **Adding March 2025:** upload the March EEA files as a new delivery folder, add `land_weather("2025-03-01", "2025-03-31")` to `01_ingest`, and add `"2025-03"` to `MONTHS` in `04_curate`. Daylight saving time on 30 March is handled because all joins use UTC.

---

## Configuration

| Setting | Where | Default | Meaning |
| --- | --- | --- | --- |
| `MONTHS` | `04_curate`, cell 1 | `["2025-01", "2025-02"]` | Processing period (Budapest calendar months) |
| `MIN_CAPTURE_PCT` | `04_curate`, cell 1 | `75` | Minimum share of valid hours for a station-month to be used (EEA convention) |
| `EEA_UTC_OFFSET_HOURS` | `transforms.py` | `1` | Assumed time zone of EEA hourly timestamps (UTC+1) |
| `LAT`, `LON` | `01_ingest`, cell 2 | `47.4979, 19.0402` | Weather point for the whole city |

---

## Assumptions and limitations

- **EEA hourly timestamps are assumed to be UTC+1.** The EEA Parquet documentation does not state the time zone. Average NO₂ by local hour peaks at 7–8 and 18–19, consistent with rush hours, but this cannot prove a one-hour offset.
- **One weather point for the whole city.** Wind and rain differ across Budapest.
- **"Traffic" is one station (HU0041A).** HU0045A is excluded by the 75% rule (0% valid hours in January, 49.7% in February).
- **Two winter months only**, with about 90 windy hours per station type.
- **Correlation, not causation.** Calm hours may also be night-time or colder hours.

---

## Stopping and deleting the resources

Databricks Free Edition has no costs, and serverless compute stops automatically after a run. To remove the project completely:

1. *Jobs & Pipelines → airq_pipeline → ⋮ → Delete job.*
2. In the SQL editor, drop the schema with all tables and the raw volume:
   ```sql
   DROP SCHEMA workspace.airq CASCADE;
   ```
3. In Workspace, move the `airq_project` folder to the trash.

---

## Lessons learned

- **The EEA end date is exclusive.** The first download had 1,392 instead of 1,416 hours per station; the missing day was added as a new delivery instead of replacing the first one.
- **The quality gate caught a time-zone edge.** The first local hour of January (Jan 1 00:00 Budapest) is Dec 31 23:00 UTC, which had no weather. The audit failed before publishing; the fix was a new weather delivery for Dec 31.
- **Databricks Git folders failed in Free Edition.** Git folders with the Git CLI preview could not read files (`Input/output error`), and the preview cannot be disabled without admin rights. Notebooks are versioned by exporting them as source files.
