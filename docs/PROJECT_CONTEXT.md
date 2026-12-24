# Traffic Data ELT — Project Context

_Last updated: 2026-10-27_

This document is the consolidated context for the `traffic_data_ELT` repository: what the project is, how the monorepo is organised, how each runtime works, and where every responsibility lives. It is aimed at engineers (human or agent) who need to make changes without rediscovering the architecture.

---

## 1. Purpose

A Data Engineering portfolio project that ingests the [pNEUMA](https://open-traffic.epfl.ch/index.php/about/) vehicle-trajectory dataset (drone footage of Athens traffic) and demonstrates architectural scaling through two implementations of the same platform:

- **V1 — Local Prototype.** A Docker Compose stack (Airflow, PostgreSQL, dbt Core, Redash) that loads a pNEUMA sample CSV into a local PostgreSQL warehouse and transforms it with the shared dbt project.
- **V2 — Cloud Scale.** Local Airflow orchestrating a cloud pipeline: Zenodo → S3 Bronze → Databricks/Spark Silver and Gold → Neon PostgreSQL serving → shared dbt semantic marts.

Both versions reuse the same Python parsing logic (`src/traffic_data_elt/`) and the same dbt project (`dbt/traffic_dwh/`). Version-specific infrastructure lives under `v1_local/` and `v2_cloud/`; everything shared lives outside them.

Development runs from Windows → WSL2 → Dev Container → Docker-in-Docker → runtime containers. Docker-in-Docker is intentional; the host Docker socket is never mounted.

---

## 2. Repository layout

```text
traffic_data_ELT/
├── src/traffic_data_elt/        # Shared, installable Python package (shipped as a wheel)
│   ├── airflow_callbacks.py     # on_task_failure / on_pipeline_success callbacks
│   ├── config/settings.py      # AwsConfig, NeonConfig, BronzeTransferConfig, Settings
│   ├── extract/
│   │   ├── pneuma.py           # Shared pNEUMA source-format parser (frozen contract)
│   │   └── zenodo.py           # Zenodo streaming/download logic
│   ├── load/
│   │   ├── raw_loader.py       # V1 PostgreSQL raw loading + audit writes
│   │   ├── bronze_ingest.py    # V2 ranged-multipart Bronze ingestion (resumable)
│   │   └── s3_uploader.py     # Streamed S3 upload helper
│   ├── databricks/             # V2 runtime modules (deployed inside the wheel)
│   │   ├── bootstrap.py        # UC volumes, versioned wheel, notebook deploy, CLI seam
│   │   ├── bronze_reader.py    # S3 ZIP download, extraction, marker validation, cleanup
│   │   ├── uc_volumes.py       # UC volume addressing + temp-volume lifecycle
│   │   ├── silver_writer.py    # Executor-parallel parse → Silver Parquet on S3
│   │   ├── silver_validator.py # Three-way Silver validation split + reject gate
│   │   ├── gold_transformer.py # Silver frames → Gold trajectory_summary
│   │   ├── gold_validator.py   # Gold post-write validation
│   │   ├── gold_parity.py      # Pure-Python V1/V2 field-level parity comparison
│   │   ├── neon_loader.py      # Gold → Neon staging COPY, validation, publish
│   │   ├── production_pipeline.py # Job params, Bronze idempotency, Silver run promotion/retention
│   │   └── schemas/            # silver / gold / serving StructTypes + bounds + DDL
│   ├── transform/              # Reserved for shared transformation logic
│   └── utils/logging.py        # Logger factory
├── dbt/traffic_dwh/            # The single shared dbt project (both V1 and V2)
├── tests/                      # unit/ and integration/ suites + fixtures manifest
├── scripts/                    # Operational entry points (smoke tests, bootstrap, validation)
├── docs/                       # Architecture and operational documentation
├── v1_local/                   # V1 runtime: compose.yaml, airflow/dags, postgres/init, redash
└── v2_cloud/                   # V2 assets: airflow/dags, aws/{iam,s3}, databricks/{notebooks,jobs,schemas}, postgres
```

Generated/runtime artifacts are never committed: `build/`, `dist/`, `dbt/traffic_dwh/target|logs`, Airflow logs, `__pycache__`, local data extracts, `.env` files, and `.agents/` workflow run reports.

---

## 3. Source-format contract (shared parser)

`src/traffic_data_elt/extract/pneuma.py` is the single authority for the pNEUMA source format and is treated as a frozen contract reused unchanged by V1 and V2:

- A logical vehicle record is `4 vehicle fields + N × 6 frame fields`.
- Frame fields: latitude, longitude, speed, longitudinal acceleration, lateral acceleration, timestamp.
- The parser performs logical vehicle-record reconstruction across physical lines, contextual repair of known numeric/source splits, field-position preservation, and malformed-record rejection (counted, not silently dropped).
- **Units:** the source records speed in km/h and acceleration in m/s². The parser never converts; `PneumaRecord.avg_speed_ms` / `speed_ms` carry the raw km/h source value (the field names predate this convention). The km/h → m/s conversion (÷ 3.6) happens exactly once per lineage at one normalisation boundary per version: V2 Silver (`silver_writer`) and V1 dbt staging (`stg_vehicle_trajectories`). Silver, Gold, Neon, and the dbt marts therefore all hold genuine m/s.
- The parser accepts stream/line-iterable sources so the same rules run locally (V1 file), on Databricks executors (V2 `mapInArrow` tasks), and in unit tests.

---

## 4. V1 — Local Prototype

Runtime stack, defined in `v1_local/compose.yaml` and configured through `v1_local/.env`:

- Services: `postgres`, `airflow-api-server`, `airflow-scheduler`, `airflow-dag-processor`, `redash-server`, `redash-worker`, `redis` (Redis only because Redash requires it; it stays internal).
- One PostgreSQL server hosts three logical databases — `traffic_dwh`, `airflow_meta`, `redash_meta` — each with its own application user. Schemas `raw`, `staging`, `intermediate`, `marts`, `analytics`, `audit` are created by idempotent SQL under `v1_local/postgres/init/`.
- Airflow metadata lives in PostgreSQL (never SQLite). DAGs under `v1_local/airflow/dags/` stay thin and call reusable functions from the shared package.
- Exposed ports: PostgreSQL 5432, Airflow 8080, Redash 5000. Named volumes persist service data on the `traffic_v1` network.
- Redash connects to the warehouse database only; its metadata stays logically separate.

V1 data flow: sample CSV → Airflow → Python extractor + `RawLoader` (psycopg COPY into `raw.vehicle_trajectories`, audit row into `audit.pipeline_runs`) → dbt staging → intermediate → marts → Redash.

`RawLoader` writes its audit record on an autocommit connection (so the audit row survives a rolled-back load transaction) and restores the caller's prior autocommit state afterwards.

---

## 5. V2 — Cloud Scale

### 5.1 End-to-end flow

```text
Zenodo (~15.76 GB archive)
  → local Airflow: resumable ranged-multipart stream upload (no local staging of the archive)
  → S3 Bronze (immutable compressed ZIP)
  → Databricks: download to UC-managed ephemeral volume, unzip ALL CSV members
  → shared pNEUMA parser on Spark executors (one CSV per task)
  → S3 Silver (run-versioned, normalised frame-level Parquet, snappy, ~256 MB objects)
  → Databricks/Spark: aggregate Silver → S3 Gold trajectory_summary Parquet
  → Neon PostgreSQL: compact serving table (source-scoped publish)
  → shared dbt project (v2_<branch> target): semantic marts, tests, docs
  → Analytics / BI
```

### 5.2 S3 lake layout (one bucket, prefix-partitioned medallion)

```text
s3://<bucket>/
├── bronze/[env/]pneuma/<archive>.zip
├── silver/[env/]pneuma/trajectories/
│   ├── _CURRENT                      # tiny control object naming the promoted run
│   └── runs/<run_id>/
│       ├── _all/                     # staging child written by write_silver (reclaimed after split)
│       ├── _passing/                 # AUTHORITATIVE dataset Gold reads
│       ├── _failed/                  # quarantined row-value failures (Parquet)
│       └── _diagnostics/              # failed + suspicious rows as CSV for manual review
└── gold/[env/]pneuma/trajectory_summary/
```

- The optional `env` segment sits **between** the layer prefix and the data prefix (`silver/test/pneuma/...`), so test data is a sibling of the production leaf and a recursive production read can never glob it. Production omits it.
- Each Silver run writes to an immutable run prefix (`runs/<run_id>/`). Promotion is the act of pointing the tiny `_CURRENT` control object at the validated run — never a copy or rewrite of Silver data. Gold receives exactly the run's `_passing/` child, never the run root (a container) and never the parent `trajectories/` directory.
- After the whole DAG succeeds, every run prefix except the promoted one is removed; `_CURRENT` sits beside `runs/` and is untouched by cleanup.

### 5.3 Silver write (`databricks/silver_writer.py`)

- Executor-parallel parsing: a one-row-per-CSV-path DataFrame is repartitioned and parsed inside `DataFrame.mapInArrow` tasks — one whole CSV per task (never byte-split, preserving the parser's cross-frame inference), yielding bounded Arrow record batches. The driver never holds row data; there is no `collect()`/`toPandas()`. `mapInArrow` keeps the path Serverless-safe (no RDD APIs).
- `write_silver` requires a run-versioned output path containing `/runs/` and rejects the canonical parent, so failed runs cannot corrupt the current snapshot.
- Object sizing: `records_per_object` derives rows per ~256 MiB object from a configurable compressed-bytes-per-row figure (default 11, measured: 17 GB / 1,657,948,131 rows), applied as `maxRecordsPerFile` (~24.4M rows); `target_partition_count` plus a deterministic `repartition(n)` merge backstop collapses per-CSV partitions into ~256 MB objects. AQE coalescing is unusable because Databricks Serverless locks `spark.sql.adaptive.*`.
- Provenance columns `bronze_key` and `ingested_at` are stamped on every row; `SilverWriteResult` reports csv_count, output_file_count, distinct_source_files, target_partitions and totals derived from a post-write Parquet scan.

### 5.4 Silver validation (`databricks/silver_validator.py`)

- **Structural checks are hard** (fail the run regardless of any fraction): Parquet readability, non-empty dataset, exact schema field names/types, V1/V2 row-count parity, nulls in non-nullable fields, populated `source_file`/`bronze_key`, and Invariant C — union-distinct `source_file` over passing+failed rows must equal the archive CSV member count.
- **Row-value checks are tolerated per row and quarantined**: speed above `SPEED_MAX_MS` (75 m/s — catches a missing km/h→m/s conversion, since real post-conversion speeds peak near 200/3.6), coordinates outside the Athens bbox, negative speed, invalid analytic vehicle types (`undefined`, `pedestrian`), NaN average speed. The run fails only when `failed_fraction > SILVER_MAX_REJECT_FRACTION` (default 0.01; inclusive at exactly the budget; 0.0 fails on any bad row).
- The split writes only to children of the run root (fixing the earlier run-root overwrite that wiped `_failed/`/`_diagnostics/`), and the `_all/` staging child is reclaimed after the split via a Serverless-safe delete (`dbutils.fs.rm`, IPython-namespace dbutils, or JVM Hadoop FS fallback).
- A suspicious band (speed > 150 km/h or avg speed > 100 km/h) copies rows to `_diagnostics/` without affecting `.passed`.
- Underscore-prefixed siblings are skipped by Spark's Hadoop path filter and pyarrow dataset discovery, so Gold and the DAG's metadata reads see only validated rows.

### 5.5 Bronze handling (`databricks/bronze_reader.py`, `uc_volumes.py`)

- `download_and_extract` extracts **every** CSV member of the archive (one per drone/session) into a stable, archive-keyed shared directory `<volume_root>/extracted/<archive>/`, guarded by a `_EXTRACT_COMPLETE` marker (member count + basenames) written only after a fully successful extraction.
- Reruns validate the prior extraction from the marker alone (`extraction_self_valid` — every recorded CSV exists and is non-empty) **before** downloading the ~15 GB ZIP, and reuse it when proven complete; stale/invalid state is discarded and re-extracted from the authoritative ZIP.
- Per-run cleanup removes the run ZIP and run directory but retains the shared extraction; it is dropped only when the whole pipeline succeeds and the orchestrator tears down the `v2_temp` UC volume.
- UC volume addressing (`uc_volume_path`) and teardown (`drop_temp_volume`, which refuses to touch the durable `v2_artifacts` volume) live in `databricks/uc_volumes.py` and are re-exported from `bronze_reader` for backward compatibility.

### 5.6 Gold and Neon serving

- `gold_transformer.build_trajectory_summary` reproduces the V1 `int_vehicle_trajectory_summary` semantics in Spark (frame counts, duration, distance, start/end time and coordinates, speed min/max/avg per trajectory) and asserts the projection order equals the Gold contract; `write_gold` writes Parquet to the Gold prefix.
- `gold_validator` runs the post-write Gold checks (row/trajectory counts, frame conservation, schema, bounds, KPI sanity).
- `neon_loader.load_gold_to_neon` streams Gold rows to the driver via `toLocalIterator` (bounded memory), COPYs into a staging table, validates staging, then publishes in a single transaction. Default mode is **source-scoped replace**: delete only the `source_file` values present in the batch, then insert — idempotent for reruns of the same sources and preserving unrelated sources. Explicit full refresh uses `TRUNCATE`.
- Neon stores compact Gold-derived serving data only (target ≤ 300–350 MB total footprint); frame-level Silver never reaches Neon. Storage reporting uses measured `pg_*_size` values (`measure_storage`); no fixture-based linear projections.
- Production writes require an explicit `ALLOW_PRODUCTION_WRITE=true`; the Neon API key (control plane) is always distinct from the database password (data plane), and the password reaches Databricks only through the `v2-neon`/`db-password` secret scope via stdin.

### 5.7 Orchestration DAG (`v2_cloud/airflow/dags/traffic_data_v2_production.py`)

The DAG stays thin: every task calls packaged helpers. Task order:

```text
preflight_config → preflight_databricks → preflight_neon_production
→ ensure_artifact_volume → ensure_versioned_wheel → ensure_databricks_notebooks → ensure_v2_temp
→ ingest_full_bronze (retries=2; resumable multipart) → validate_bronze
→ run_full_silver (fresh silver_run_id per attempt) → validate_silver (metadata-only read of _passing/ + _CURRENT promotion)
→ run_full_gold (reads exactly the _passing/ child) → validate_gold
→ load_neon_production → validate_neon_production
→ run_dbt_v2_production → validate_dbt_production
→ cleanup_old_silver_runs → drop_v2_temp_volume → verify_v2_temp_removed → pipeline_success
```

- Silver-run retention (`cleanup_old_silver_runs`) runs only on ALL_SUCCESS after the whole pipeline: a midway failure deliberately leaves the previous good snapshot and the failed run in place for diagnosis. The task resolves the run to keep from the XCom cfg, falls back to the persisted `_CURRENT` pointer so it is runnable standalone, and skips cleanly when neither exists.
- Airflow-side Silver/Gold/Neon gates read Parquet metadata and small SQL aggregates only; the heavy invariants run on Spark inside the notebooks.
- `production_pipeline.py` builds job parameters (always passed through a no-secrets assertion), submits/polls Databricks notebook jobs, provides Bronze idempotency inspection (a retry must not re-transfer ~15 GB when a valid object exists), and implements Silver promotion/retention (`write_silver_current`, `read_silver_current`, `resolve_keep_run_id`, `cleanup_old_silver_runs`).

### 5.8 Databricks notebooks and deployment (`v2_cloud/databricks/`)

- Notebooks (`silver_pipeline.py`, `gold_pipeline.py`, `serving_pipeline.py`) are cell-by-cell orchestration assets; runtime logic is imported from the wheel (`traffic_data_elt.databricks.*`). The Silver notebook takes `SILVER_RUN_ID` from the orchestrator (UUID fallback), estimates `APPROX_TOTAL_ROWS` from extracted CSV bytes (~59 source bytes/frame measured) unless the parameter pins it, passes the reject-fraction gate and archive CSV count into validation, and surfaces the full split accounting.
- Fresh-workspace prerequisites (not created by the bootstrap): a UC storage credential backed by the IAM role plus an S3 external location (sample configs under `v2_cloud/aws/`), and the Neon secret scope populated by `scripts/bootstrap_databricks_neon_secret.py`.
- `databricks/bootstrap.py` creates the `v2_temp` and `v2_artifacts` volumes programmatically, deploys a versioned wheel, and imports notebooks. Wheel identity: the git SHA is carried in the PEP 427 build-tag slot as `0_<sha>` (build tags must start with a digit), and `resolve_wheel_identity` appends a short content fingerprint of `pyproject.toml` + `src/**` when the working tree is dirty — so a wheel built from uncommitted source can never be mistaken for, or reuse, the committed-SHA artifact. The shared CLI seam (`databricks_argv`, `default_command_runner(stdin=...)`) strips `DATABRICKS_HOST` and passes secrets via stdin only.

---

## 6. dbt — one shared semantic layer

`dbt/traffic_dwh/` is the only dbt project; V1 and V2 differ only by target/profile, never by duplicated models.

- Layers: `staging` (clean/cast/rename; km/h→m/s for V1), `intermediate` (`int_vehicle_trajectory_summary` — the V1 counterpart of the V2 Spark Gold build), `marts` (`fct_vehicle_trajectories`, `dim_vehicle_type`), `serving` (V2 Gold-derived source definitions).
- Environment selection is configuration-only (profiles with `env_var()`; V2 uses `v2_<branch>` targets). V2 does not re-run the full V1 `staging+` chain — Spark owns heavy parsing/aggregation; dbt owns business naming, KPIs, tests, docs, and BI-facing models. Large fact-style models are views over physical serving tables where a full copy would duplicate storage.
- Data-quality tests cover accepted `vehicle_type` values (including `bicycle`), uniqueness of the trajectory grain, non-null constraints, speed/time sanity, and source-coverage invariants; critical failures stop downstream processing.

---

## 7. Configuration, secrets, and safety

- Runtime configuration comes from environment variables / `.env` files; only `.env.example` templates are committed (`v2_cloud/.env.example`, root `.env.example`). Never committed: real `.env` files, AWS credentials, tokens, private keys, connection strings containing secrets, database dumps, raw production data.
- Notable knobs: `SILVER_MAX_REJECT_FRACTION` (Silver row-value gate, default 0.01), `UC_CATALOG`/`UC_SCHEMA`/`UC_VOLUME`, `APPROX_TOTAL_ROWS` / `APPROX_BYTES_PER_ROW` (Parquet sizing), `NEON_BRANCH` + `ALLOW_PRODUCTION_WRITE`, `DROP_TEMP_VOLUME_ON_SUCCESS`.
- `AwsConfig` is the single source of S3 path composition (`bronze/silver/gold_key`, run-versioned Silver helpers, canonical `s3://` roots). New path logic belongs there, not in ad-hoc string building.
- Docker-in-Docker is intentional but is not a security boundary; host socket mounting is prohibited. AWS credentials never live in source, DAGs, Dockerfiles, Compose files, or committed dbt profiles.
- GitGuardian (ggshield) runs as a pre-commit hook; findings must be understood, never blanket-suppressed.

---

## 8. Testing and quality gates

- `tests/unit/` covers the shared package without cloud credentials: parser contracts (including source-unit preservation), path algebra (env sibling isolation, run prefixes, `_CURRENT` placement), Silver writer seams and sizing derivations, validator boundary algebra and quarantine behaviour, Bronze extraction markers and rerun reuse, bootstrap wheel identity (clean vs dirty tree, PEP 427 validity), promotion/retention with a fake S3 client, Neon loader SQL/publish modes, serving/gold schema contracts, and DAG structure/edges/trigger rules.
- `tests/integration/` runs the live paths (Spark parity, Gold V1/V2 field-level parity, Neon source-scoped publish) and self-skips when its environment variables are absent.
- The fixture manifest `tests/fixtures/pneuma_sample_expectations.toml` pins expected vehicle/frame/rejected counts and defines `test` as the env segment for isolated integration paths.
- CI (`.github/workflows/ci.yml`) runs `ruff check .` and the full pytest suite on every push and pull request. Pre-commit runs GitGuardian and Ruff; the Databricks notebooks are excluded from Ruff (cell magics are not valid Python), both in `pyproject.toml` and in the pre-commit config (explicit paths bypass Ruff's own exclusions).
- Ruff policy: explicit rule set (E, F, I, UP, SIM, PLE, PLW, BLE, PIE, FURB, S, RUF) with documented global ignores (lazy heavy-dep imports, code-controlled internal SQL) and per-file ignores for tests, DAGs, scripts, callbacks, schema proxies, and the frozen parser file.

---

## 9. Operational notes

- **Idempotency.** Bronze ingest resumes multipart uploads from the next missing part and skips transfer when a valid object already exists; Silver runs are fresh immutable prefixes; Neon publish is source-scoped delete+insert; dbt runs are rerunnable; Postgres init SQL is idempotent.
- **Rerun cost control.** A Silver rerun reuses the proven-complete extraction on the UC volume and never re-downloads/re-extracts the Bronze archive; the shared extraction is reclaimed only at full-pipeline success.
- **Failure posture.** Silver/Gold validation failures retain the UC working state for diagnosis; `_failed/` and `_diagnostics/` siblings keep quarantined rows inspectable; the DAG's retention step runs only after every downstream task succeeds.
- **Observability.** Every layer stamps provenance (`bronze_key`, `ingested_at`, `source_file`, run ids) and reports counts (vehicles, frames, rejected records, output file counts, split accounting, measured Neon storage) without logging secrets or full connection strings.

---

## 10. Where to make changes

| Change | Location |
|---|---|
| Source-format parsing rules | `src/traffic_data_elt/extract/pneuma.py` (frozen contract; changes must be justified for both V1 and V2) |
| S3 path/keys, env isolation, run prefixes | `src/traffic_data_elt/config/settings.py` (`AwsConfig`) |
| Silver parse/write/sizing | `src/traffic_data_elt/databricks/silver_writer.py` + unit tests |
| Silver quality gate / quarantine | `src/traffic_data_elt/databricks/silver_validator.py` + unit tests |
| Bronze extraction / UC volume lifecycle | `src/traffic_data_elt/databricks/bronze_reader.py`, `uc_volumes.py` |
| Gold build/validation, Neon serving | `src/traffic_data_elt/databricks/gold_*.py`, `neon_loader.py`, `schemas/` |
| Job parameters, promotion, retention, Bronze idempotency | `src/traffic_data_elt/databricks/production_pipeline.py` |
| Wheel/volume/notebook deployment | `src/traffic_data_elt/databricks/bootstrap.py` |
| V2 orchestration (task graph only) | `v2_cloud/airflow/dags/traffic_data_v2_production.py` |
| Notebook orchestration assets | `v2_cloud/databricks/notebooks/` |
| Semantic models, tests, docs | `dbt/traffic_dwh/` |
| V1 runtime stack | `v1_local/` (compose, init SQL, DAGs, Redash) |
| Operational scripts (smoke tests, secret bootstrap, target validation) | `scripts/` |
| Architecture docs | `docs/`, `v2_cloud/databricks/README.md`, root `README.md` |
