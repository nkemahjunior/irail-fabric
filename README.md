# irail-fabric[README.md](https://github.com/user-attachments/files/35691454/README.md)
# iRail punctuality pipeline on Microsoft Fabric

[![lint](https://github.com/nkemahjunior/irail-fabric/actions/workflows/lint.yml/badge.svg)](https://github.com/nkemahjunior/irail-fabric/actions/workflows/lint.yml)

An end-to-end data pipeline that collects live departure data for 13 Belgian railway stations every 10 minutes, models it into a star schema, checks its quality, and serves a Power BI report on train punctuality.

Built on Microsoft Fabric (lakehouses, PySpark notebooks, Delta Lake, Data Factory pipelines, Direct Lake, Power BI), with everything in Git, a lint check on every pull request, and a dev → prod deployment pipeline.

![Overview page](docs/images/report-overview.png)

**Questions it answers:** How punctual are Belgian trains really? Which stations, hours and train types are worst, and why?

---

## Architecture

```mermaid
flowchart LR
    API[iRail API<br/>liveboards, disturbances, stations]

    subgraph pl_ingest[pl_ingest · every 10 min]
        ING[nb_ingest_irail]
    end

    subgraph pl_transform[pl_transform · hourly]
        S[nb_bronze_to_silver] --> DQS[nb_dq_checks<br/>layer=silver]
        DQS --> G[nb_silver_to_gold]
        G --> DQG[nb_dq_checks<br/>layer=gold]
    end

    API --> ING
    ING --> B[(lh_bronze<br/>raw JSON files)]
    B --> S
    S --> SV[(lh_silver<br/>Delta tables)]
    SV --> G
    G --> GD[(lh_gold<br/>star schema)]
    GD --> SM[sm_irail<br/>Direct Lake model]
    SM --> R[rpt_irail<br/>Power BI report]
    DQG -. on fail or skip .-> D[Discord alert]
```

| Layer | Storage | What it holds |
|---|---|---|
| Bronze | `lh_bronze/Files/raw/<endpoint>/date=YYYY-MM-DD/` | Raw API responses as JSON, exactly as received |
| Silver | `lh_silver` Delta tables | Cleaned, flattened, deduplicated: `departures`, `disruptions`, `stations` |
| Gold | `lh_gold` Delta tables | Star schema for analysis: `fact_departure` + 4 dimensions, plus `dq_results` |

## Tech stack

Microsoft Fabric · OneLake · PySpark & Spark Structured Streaming · Delta Lake (MERGE, time travel) · Data Factory pipelines · Variable libraries · Direct Lake semantic model · DAX · Power BI (PBIR format) · Git integration with GitHub · GitHub Actions + Ruff · Fabric deployment pipelines

---

## How it works

### 1. Ingestion (`nb_ingest_irail`, every 10 minutes)
- Calls the [iRail API](https://docs.irail.be/) for the liveboard of each tracked station, the current disturbances, and (once a day) the full station list.
- Saves each response unchanged as JSON in bronze, partitioned by date. Files are written to a temporary name first and then renamed, so a half-written file is never picked up.
- HTTP retries with exponential backoff for rate limits (429) and server errors (5xx); a polite pause between calls and an identifying User-Agent.
- All settings (base URL, station IDs, pause) live in the variable library `vl_irail`, not in code.

### 2. Bronze → silver (`nb_bronze_to_silver`)
- **Incremental:** Spark Structured Streaming with `trigger(availableNow=True)` and a checkpoint, so each run processes only files it hasn't seen yet.
- **Fixed schema:** the inferred schema is saved once and reused, so a strange API response can't silently change the table.
- **Latest observation wins:** the same departure appears in many liveboard snapshots as its delay changes. A window function keeps the newest snapshot per departure, and a Delta `MERGE` upserts it (`first_seen_at` keeps the earliest sighting).
- **Idempotent:** re-running never creates duplicates.

### 3. Silver → gold (`nb_silver_to_gold`, `nb_build_calendar_dims`)
A Kimball star schema at the grain of **one row per scheduled departure from a tracked station**.

```mermaid
erDiagram
    fact_departure }o--|| dim_date : date_key
    fact_departure }o--|| dim_time : time_key
    fact_departure }o--|| dim_station : station_id
    fact_departure }o--|| dim_train_type : train_category
```

- `fact_departure` loads incrementally with a `last_seen_at` watermark and `MERGE`.
- `dim_station` and `dim_train_type` are small and fully rebuilt each run (SCD type 1).
- `dim_date` (with Belgian public holidays) and `dim_time` (1,440 minutes with day parts and peak flags) are built once.

Column definitions: [docs/data-dictionary.md](docs/data-dictionary.md).

### 4. Data quality (`nb_dq_checks`)
Runs after each layer, with a `layer` parameter. Every result is appended to `lh_gold.dq_results`, and any failure fails the pipeline.

| Layer | Checks |
|---|---|
| Silver | Unique keys, required keys not null, delays between 0 and 12 hours, newest data under 45 minutes old |
| Gold | Unique `departure_id`, no orphan keys against any dimension, fact row count equals silver |

### 5. Orchestration and alerting
- `pl_ingest`: every 10 minutes, 10-minute timeout, retries.
- `pl_transform`: hourly at :05, concurrency 1 (runs never overlap); silver → checks → gold → checks, all notebooks in one shared Spark session (high concurrency, session tag) to save start-up time and capacity.
- On failure **or** a skipped step, a Web activity posts to a Discord channel. The webhook URL lives in a Fabric connection, never in Git.

![A successful pl_transform run](docs/images/pl-transform-run.png)

### 6. Semantic model and report
- `sm_irail`: Direct Lake on `lh_gold`, so the report reads the Delta tables directly with no import or refresh. Many-to-one, single-direction relationships; `dim_date` marked as date table.
- Measures: `Departures`, `Avg delay (min)`, `Median delay (min)`, `On-time %`, `Delayed 5+ min %`, `Cancelled %`, `Platform changes`, `Punctuality (NMBS, <6 min)`.
- `rpt_irail`: four pages (Overview, Stations, Time patterns, Train types), a custom theme, page navigation, slicers synced across pages, and titles that state the finding.

| | | |
|---|---|---|
| ![Stations](docs/images/report-stations.png) | ![Time patterns](docs/images/report-time-patterns.png) | ![Train types](docs/images/report-train-types.png) |

---

## Development workflow

- **Everything in Git.** Notebooks, pipelines, lakehouses, the variable library, the semantic model (TMDL) and the report (PBIR) are synced to the `fabric/` folder of this repo.
- **Feature workspaces:** changes are made in a temporary workspace branched out from `main`, then merged by pull request.
- **Environments:** `irail-dev` is connected to `main`; `irail-prod` is never edited by hand and only receives items through the deployment pipeline `irail-deploy`. Fabric auto-binds the notebooks and the semantic model to prod's own lakehouses.

## Design decisions

| Decision | Why |
|---|---|
| Bronze stays as raw JSON files, no bronze table | Keeps an exact copy of what the API returned; silver can always be rebuilt from it |
| Incremental streaming + MERGE instead of full reloads | Cost grows with new data only, and reruns are safe |
| Star schema in gold | Fast, simple measures in Power BI; one definition of each metric |
| Config in a variable library, secrets in connections | Code is identical across environments; nothing sensitive in Git |
| Prod receives deployments but runs no schedules | The project ran on one shared trial capacity; running both environments would double API calls and capacity use. In a real setup prod would run and dev would use test data |
| Data checks fail the pipeline | Bad data should stop before it reaches the report, not after |

## Findings

*(November 2026: about 145,000 departures from 13 stations.)*

- **The typical train is on time:** the median delay is 0.0 minutes, while the average is 1.3 minutes. A small number of long delays pulls the average up.
- **On-time share (under 1 minute late): 76.8%.** Using NMBS's own definition (under 6 minutes), punctuality comes out at **93.6%**.
- **Delays accumulate along routes and through the day.** Brussels-Central, -North and -South (junctions with through traffic) score worst; termini such as Genk score best. The evening peak is the worst part of the day, followed by the morning peak; nights are almost always on time.
- **International trains are the most delayed**: they arrive with delays picked up on foreign networks.

## Known limitations

- **Punctuality is higher than official figures.** NMBS reports roughly 85–90%; this pipeline shows 93.6%. Likely reasons: cancellations are under-captured (0.2%); the delay used is the last one seen *before* departure, so delays that grow afterwards are missed; and NMBS measures at different points along the route.
- **Station-level rates for small stations** (e.g. Diepenbeek) rest on few departures and swing more.
- **13 stations only:** a sample, not the whole network.
- **Prod has no data**, by design (see design decisions).
- **One shared trial capacity:** a busy capacity caused `430 TooManyRequestsForCapacity` failures on one day; mitigated with retries, longer retry intervals and session sharing.

## What I'd do next

- Deploy with [fabric-cicd](https://github.com/microsoft/fabric-cicd) from GitHub Actions instead of clicking, with per-environment parameters (lakehouses, schedules).
- An `environment` value in the variable library and an *If condition* at the start of each pipeline, so pipelines in non-prod workspaces never run by accident.
- Capture the delay *after* departure (vehicle endpoint) to close the gap with official punctuality.
- A `fact_disruption` table and report page linking disruptions to delays.
- `ruff format --check` in CI.

## Repository structure

```
.github/workflows/lint.yml     Ruff lint on every pull request and push to main
ruff.toml                      Lint settings
docs/                          Data dictionary and screenshots
fabric/
  vl_irail.VariableLibrary/    Settings: API URL, station IDs, pause
  lh_bronze|silver|gold.Lakehouse/
  nb_ingest_irail.Notebook/    API → bronze
  nb_bronze_to_silver.Notebook/
  nb_build_calendar_dims.Notebook/
  nb_silver_to_gold.Notebook/
  nb_dq_checks.Notebook/
  pl_ingest.DataPipeline/      Every 10 minutes
  pl_transform.DataPipeline/   Hourly: silver → checks → gold → checks
  sm_irail.SemanticModel/      Direct Lake model (TMDL)
  rpt_irail.Report/            Power BI report (PBIR)
```

## How to rebuild it

1. Create a Fabric workspace on a Fabric or trial capacity, and connect it to a fork of this repo (Workspace settings → Git integration, folder `fabric`). Fabric creates all items.
2. Create a Web v2 connection to your own Discord webhook and select it in the `notify_failure` activity of `pl_transform`.
3. Run `nb_build_calendar_dims` once.
4. Turn on the schedules of `pl_ingest` and `pl_transform`. After the first hourly run, the report shows data.

---

Data: [iRail API](https://docs.irail.be/) (open data from NMBS/SNCB). Built by me as a portfolio project, November 2026.
