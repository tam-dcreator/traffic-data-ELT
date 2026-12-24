# V2 — Databricks / Spark Processing

This directory contains the Databricks/Spark processing layer for V2.

Two stages are implemented:

- **Silver** — reads S3 Bronze, runs the shared pNEUMA parser, writes S3 Silver
  (normalised frame-level Parquet).
- **Gold** — reads S3 Silver, aggregates to the trajectory level (the Spark
  implementation of the V1 dbt `int_vehicle_trajectory_summary`), writes S3 Gold
  (`trajectory_summary`).

## Transformation boundary

```
Silver   → normalised frame-level canonical data (one row per frame)
Gold     → trajectory-level computational aggregates (one row per trajectory)
Neon/dbt → later serving + semantic layer (business naming, marts, tests, docs)
```

Gold performs the heavy trajectory aggregation that V1 previously did in
PostgreSQL/dbt. The business-semantic dbt layer (dimensional models, KPI naming,
lineage, documentation) is **not** moved into Gold — it stays a dbt
responsibility after Gold-derived data reaches Neon in a later milestone.

---

## Architecture

```
S3 Bronze
└── bronze/pneuma/pNEUMA_dataset.zip       ← immutable compressed source
        │
        │  download_and_extract()
        ▼
UC Managed Volume (temporary only)
/Volumes/<catalog>/<schema>/v2_temp/
├── runs/<run_id>/source/pNEUMA_dataset.zip   ← per-run temporary ZIP copy
└── extracted/<archive>/*.csv                 ← shared extraction (reused on rerun)
        │
        │  PneumaExtractor.extract_from_lines(...)
        ▼
Spark DataFrame  (explicit Silver schema)
        │
        │  write_silver()  — AQE coalesce + repartition backstop → ~256 MB objects
        ▼
S3 Silver  (run-versioned prefix silver/pneuma/trajectories/runs/<run_id>/)
        │
        │  validate_silver()  — strict on real Spark
        │  structural checks HARD; row-value checks (speed/coord bounds,
        │  negative speed) TOLERATED via a fractional gate — failing rows are
        │  quarantined to a _failed/ sibling and copied to _diagnostics/, and
        │  the run fails only when failed_fraction > SILVER_MAX_REJECT_FRACTION.
        │  The run prefix is rewritten to PASSING rows; the _failed/ and
        │  _diagnostics/ siblings are invisible to Gold/metadata reads (Spark
        │  and pyarrow skip underscore-prefixed paths).
        ▼
Cleanup /Volumes/.../runs/<run_id>/        ← per-run ZIP + run dir removed after
                                             validation passes; the shared
                                             extracted/<archive>/ dir is RETAINED
                                             for rerun reuse and dropped only when
                                             the whole pipeline succeeds (v2_temp drop)
```

**Durable state after a successful run:**

```
S3 Bronze  →  immutable compressed source ZIP
S3 Silver  →  normalised Parquet (PASSING rows at the run prefix)
```

The Unity Catalog volume is temporary working storage only. The per-run ZIP
and run directory are removed after successful Silver validation; the shared
`extracted/<archive>/` extraction is retained so a rerun can skip re-extraction
and is dropped only when the full pipeline succeeds (the `v2_temp` volume drop).

---

## Directory layout

The reusable **runtime modules** live in the installable shared package under
`src/traffic_data_elt/databricks/` (they ship inside the `traffic-data-elt`
wheel, so notebooks import `traffic_data_elt.databricks.*` from a versioned
artifact). Only **orchestration assets** — notebooks, job definitions, schema
DDL helpers, and contract docs — live under `v2_cloud/databricks/`.

```
src/traffic_data_elt/databricks/     ← runtime modules (shipped in the wheel)
├── bronze_reader.py         ← S3 ZIP download, UC volume extraction (ALL CSVs), cleanup
├── uc_volumes.py            ← UC volume path + temp-volume lifecycle (drop_temp_volume)
├── silver_writer.py         ← PneumaRecord → Spark DataFrame → S3 Parquet (km/h → m/s)
├── silver_validator.py      ← strict Silver post-write validation
├── gold_transformer.py      ← Silver frames → trajectory_summary → S3 Gold
├── gold_validator.py        ← strict Gold post-write validation
├── gold_parity.py           ← pure-Python V1/V2 field-level parity comparison
├── neon_loader.py           ← S3 Gold → Neon serving load/publish + measured storage
├── bootstrap.py             ← UC volume/wheel/notebook bootstrap (CLI seam)
├── production_pipeline.py   ← path resolution + Bronze idempotency helpers
└── schemas/
    ├── silver_schema.py     ← explicit Silver StructType + validation bounds
    ├── gold_schema.py       ← explicit Gold StructType + rounding/tolerance
    └── serving_schema.py    ← Neon serving DDL + measured pg_*_size queries

v2_cloud/databricks/                 ← orchestration assets only
├── README.md                ← this file
├── GOLD_CONTRACT.md         ← authoritative Gold trajectory_summary contract
├── notebooks/
│   ├── silver_pipeline.py   ← Silver orchestration notebook (cell-by-cell)
│   ├── gold_pipeline.py     ← Gold orchestration notebook (cell-by-cell)
│   └── serving_pipeline.py  ← Serving (Neon load) orchestration notebook
├── jobs/
│   ├── silver_job.yml       ← Silver Databricks Bundles job definition
│   └── gold_job.yml         ← Gold Databricks Bundles job definition
└── schemas/                 ← job/schema helpers
```

The UC working volume (`v2_temp`) and the durable wheel-artifact volume
(`v2_artifacts`) are created **programmatically** by the DAG bootstrap
(`bootstrap.ensure_temp_volume` / `ensure_artifact_volume`) — there is no
manual one-time SQL step to run.

---

## Authentication

This project uses the **Databricks CLI OAuth flow**.
No personal access token is stored in the repository or in `.env` files.

### One-time setup

```bash
# Install the Databricks CLI (if not already present)
brew install databricks/tap/databricks   # macOS
# or see https://docs.databricks.com/dev-tools/cli/install.html

# Log in to your workspace — opens a browser for OAuth
databricks auth login --host https://<your-workspace>.cloud.databricks.com

# Verify authentication
databricks current-user me
```

A profile is written to `~/.databrickscfg`.
The Databricks SDK and `databricks-connect` both read this profile automatically.

### Fresh-workspace prerequisites (required, one-time)

On a brand-new Databricks account these must exist before any Silver/Gold/
serving job can read S3 or reach Neon. They are **not** created by the DAG
bootstrap (which only makes UC volumes, deploys the wheel, and imports the
notebooks):

1. **UC storage credential + S3 external location** — the notebooks read S3 via
   a Unity Catalog external location (`spark.read.parquet("s3://...")`, no
   boto3 keys on serverless). Create a storage credential backed by the IAM
   role (`v2_cloud/aws/iam/sample-iam-config.yaml`) and an external location
   for the bucket (`v2_cloud/aws/s3/sample-s3-role-config.yaml`). Without this,
   every S3 read fails on a fresh workspace.
2. **Neon secret scope** — store the Neon password in a Databricks secret scope
   (`v2-neon` / `db-password` by default) using
   `scripts/bootstrap_databricks_neon_secret.py`. The serving job reads the
   password from this scope, never from a job parameter.

See the root `README.md` "Fresh Cloud Setup (V2, from zero)" for the full
ordered sequence.

### What NOT to do

- Do **not** put Databricks tokens in `.env` files or source code.
- Do **not** commit `~/.databrickscfg`.
- Do **not** use `DATABRICKS_TOKEN` in configuration committed to the repository.

---

## Compute — Databricks Serverless

This V2 implementation uses **Databricks Serverless Compute**.
No classic cluster, no `DATABRICKS_CLUSTER_ID`, no EC2-backed all-purpose cluster.

### Running the notebook

1. Open `notebooks/silver_pipeline.py` in the Databricks workspace via Repos.
2. Select **Serverless** as the compute target.
3. Run cells in order.

### Local Spark via databricks-connect (optional)

Serverless compute requires `databricks-connect >= 15.1`:

```bash
pip install "databricks-connect>=15.1"
```

Then in Python:

```python
from databricks.connect import DatabricksSession

spark = DatabricksSession.builder.serverless().getOrCreate()
```

No cluster ID is required.  The session connects to the workspace
identified by your CLI profile.

> **Trial workspace note:** Serverless availability depends on your
> Databricks plan and region.  If `DatabricksSession.builder.serverless()`
> raises a version compatibility error, run the pipeline directly as a
> Databricks notebook instead — notebooks on serverless compute work
> regardless of the local `databricks-connect` version.

---

## Unity Catalog temporary volume

### Why a UC volume instead of `/tmp`?

Databricks Serverless compute does not provide durable node-local storage
(`/local_disk0` is not available).  A Unity Catalog managed volume provides
a POSIX-compatible path (`/Volumes/...`) accessible from serverless compute
and persists across task retries within the same run.

### Volume creation (automatic)

The temporary `v2_temp` volume is created programmatically by the DAG bootstrap
step (`bootstrap.ensure_temp_volume`), which is equivalent to:

```sql
CREATE VOLUME IF NOT EXISTS workspace.default.v2_temp
  COMMENT 'Temporary V2 Silver pipeline working storage';
```

No manual SQL step is required. If a run opts into
`DROP_TEMP_VOLUME_ON_SUCCESS=true`, the bootstrap recreates the volume before
the next Silver run. The volume does not need to be large — the test ZIP is a
few MB; a production run extracts one CSV per drone/session into it transiently.

### Run directory structure

Each pipeline run creates an isolated sub-directory:

```
/Volumes/workspace/default/v2_temp/
└── runs/
    └── <run_id>/
        ├── source/
        │   └── <archive>.zip
        └── extracted/
            ├── <csv-1>.csv     ← every CSV member is extracted
            ├── <csv-2>.csv
            └── ...
```

`<run_id>` is a short UUID generated at notebook startup. **All** CSV members
of the archive are extracted (one per drone/session) and parsed into a single
Silver write, so every `source_file` reaches Silver. All files and the run
directory are removed after successful Silver validation.

---

## Shared package installation

The `traffic-data-elt` package must be installed on the Databricks runtime
before the notebook can import `traffic_data_elt`.

### Method A — Databricks Repos (recommended for active development)

Attach the repository via Databricks Repos and run in a notebook cell:

```python
%pip install -e /Workspace/Repos/<your-email>/traffic_data_ELT
dbutils.library.restartPython()
```

Changes to `src/traffic_data_elt/` are reflected without rebuilding.

### Method B — Wheel from UC volume

```bash
# Build locally
pip wheel . -w dist/

# Upload wheel to the UC volume using the Databricks CLI
databricks fs cp \
    dist/traffic_data_elt-0.1.0-py3-none-any.whl \
    /Volumes/workspace/default/v2_temp/wheels/traffic_data_elt-0.1.0-py3-none-any.whl
```

Then in the notebook:

```python
%pip install /Volumes/workspace/default/v2_temp/wheels/traffic_data_elt-0.1.0-py3-none-any.whl
dbutils.library.restartPython()
```

---

## Silver schema

Defined in `schemas/silver_schema.py`.

| Column | Spark type | Notes |
|---|---|---|
| `source_file` | StringType | CSV filename from Bronze ZIP |
| `track_id` | IntegerType | Vehicle identifier |
| `vehicle_type` | StringType | Car, Motorcycle, Taxi, Bus, etc. |
| `traveled_d_m` | DoubleType | Total track distance (metres) |
| `avg_speed_ms` | DoubleType | Track-level average speed (m/s) — converted from the source km/h at this Silver boundary (÷ 3.6) |
| `lat` | DoubleType | Frame latitude — valid: 37.9–38.1 |
| `lon` | DoubleType | Frame longitude — valid: 23.6–23.9 |
| `speed_ms` | DoubleType | Instantaneous speed (m/s) ≥ 0 — converted from the source km/h at this Silver boundary (÷ 3.6) |
| `lon_acc_ms2` | DoubleType | Longitudinal acceleration (m/s²) |
| `lat_acc_ms2` | DoubleType | Lateral acceleration (m/s²) |
| `timestamp_s` | DoubleType | Elapsed seconds since recording start |
| `bronze_key` | StringType | S3 Bronze object key (provenance) |
| `ingested_at` | TimestampType | UTC write timestamp (provenance) |

Schema is built lazily via `get_silver_schema()` so the module can be
imported without PySpark in local unit tests.

**Unit handling.** The pNEUMA source records speed in **km/h** and acceleration
in **m/s²**. The shared parser (`extract/pneuma.py`) preserves the source values
faithfully on `PneumaRecord.avg_speed_ms` / `speed_ms` (the field names predate
this convention; they hold the raw km/h source value) — it never converts.
The km/h → m/s conversion (÷ 3.6) happens exactly once per lineage at a single
normalisation boundary: V2 Silver (`silver_writer`) and V1 dbt staging
(`stg_vehicle_trajectories`). So `avg_speed_ms` / `speed_ms` in Silver, Gold,
Neon, and the dbt marts are genuine m/s. Accelerations are already m/s² and are
never converted.

---

## Silver validation

`silver_validator.py` runs 9 checks after every Parquet write:

1. Silver Parquet is readable by Spark
2. Row count > 0
3. V1/V2 parity: row count == 1,446,887 (when `expected_row_count` is supplied)
4. Schema field names match Silver contract
5. All field types match Silver schema — **strict failure on real Spark**
6. No nulls in non-nullable fields
7. Latitude within Athens bounding box [37.9, 38.1]
8. Longitude within Athens bounding box [23.6, 23.9]
9. Speed ≥ 0
10. `source_file` and `bronze_key` populated on all rows

**Local unit tests:** Field type check and data quality checks are skipped
when PySpark is not installed.  A warning is emitted.

**Real Databricks execution:** All checks are strict.  A type mismatch or
null violation is a `failed_check`, not a warning.  Cleanup does not run
until all checks pass.

---

## V1/V2 parity

| Metric | Expected |
|---|---|
| Logical vehicles | 922 |
| Silver frame rows | 1,446,887 |
| Rejected logical records | 0 |

A mismatch stops the milestone.  Diagnose: ZIP integrity, encoding,
newline handling, `extract_from_lines` boundary handling.

---

## Configuration

All configuration uses `v2_cloud/.env` (never committed).

Non-secret values:

| Variable | Default | Description |
|---|---|---|
| `AWS_REGION` | `eu-central-1` | S3 bucket region |
| `S3_BUCKET` | — | S3 bucket name (required) |
| `ZENODO_URL` | — | Full source-archive URL (Bronze ingestion); Bronze object name derived from URL path only |
| `S3_BRONZE_LAYER_PREFIX` | `bronze` | Bronze medallion layer prefix |
| `S3_SILVER_LAYER_PREFIX` | `silver` | Silver medallion layer prefix |
| `S3_GOLD_LAYER_PREFIX` | `gold` | Gold medallion layer prefix |
| `S3_BRONZE_DATA_PREFIX` | `pneuma` | Bronze dataset data prefix |
| `S3_SILVER_DATA_PREFIX` | `pneuma/trajectories` | Silver dataset data prefix |
| `S3_GOLD_DATA_PREFIX` | `pneuma/trajectory_summary` | Gold dataset data prefix |
| `UC_CATALOG` | `workspace` | Unity Catalog catalog name |
| `UC_SCHEMA` | `default` | Unity Catalog schema name |
| `UC_VOLUME` | `v2_temp` | Unity Catalog volume name |
| `DATABRICKS_HOST` | — | Workspace URL (override CLI profile) |

Secrets (AWS credentials, Databricks token if needed) must use Databricks
Secrets or the CLI OAuth profile — never `.env`.

---

## Job parameters (per-run runtime inputs)

These are **not** `.env`/account configuration — they are per-run inputs passed
to the Databricks notebooks as **job parameters** (notebook widgets), e.g. in a
job's `base_parameters` or the `databricks jobs submit` JSON. Each notebook
resolves a value in this order via its `_cfg()` helper:

```
notebook widget  →  environment variable (same name)  →  default
```

Required inputs have **no default** (the notebook asserts them) so a production
run can never silently fall back to a `/test/` fixture path. This is why paths
like `GOLD_INPUT_PATH` intentionally do **not** appear in `.env.example`.

Common to all pipeline notebooks:

| Parameter | Required | Default | Description |
|---|---|---|---|
| `WHEEL_PATH` | no | conventional artifact path | Versioned wheel to `%pip install` (see `scripts/deploy_databricks_artifact.py`) |

`silver_pipeline`:

| Parameter | Required | Default | Description |
|---|---|---|---|
| `S3_BUCKET` | yes | — | S3 bucket name |
| `BRONZE_KEY` | yes | — | S3 object key of the Bronze ZIP |
| `SILVER_OUTPUT_PATH` | yes | — | Full `s3://` path for the Silver Parquet output |
| `UC_CATALOG` / `UC_SCHEMA` / `UC_VOLUME` | no | `workspace` / `default` / `v2_temp` | UC volume for temp ZIP/CSV extraction |
| `EXPECTED_FRAME_ROWS` | no | — | Fixture mode only: asserts the exact Silver frame-row count |

`gold_pipeline`:

| Parameter | Required | Default | Description |
|---|---|---|---|
| `SILVER_INPUT_PATH` | yes | — | Full `s3://` path to the Silver Parquet input |
| `GOLD_OUTPUT_PATH` | yes | — | Full `s3://` path for the Gold Parquet output |
| `EXPECTED_SILVER_FRAMES` | no | — | Fixture mode only: expected Silver frame count |
| `EXPECTED_GOLD_TRAJECTORIES` | no | — | Fixture mode only: expected Gold trajectory count |
| `EXPORT_DIR` | no | — | Optional dir for the off-cluster parity export JSON |

`serving_pipeline`:

| Parameter | Required | Default | Description |
|---|---|---|---|
| `GOLD_INPUT_PATH` | yes | — | Full `s3://`/`dbfs:` path to the Gold Parquet to load |
| `NEON_DB_HOST` / `NEON_DB_NAME` / `NEON_DB_USER` | yes | — | Neon data-plane connection (non-secret) |
| `NEON_DB_PORT` / `NEON_DB_SSLMODE` | no | `5432` / `require` | Neon connection tuning |
| `NEON_SECRET_SCOPE` / `NEON_SECRET_KEY` | no | `v2-neon` / `db-password` | Databricks secret holding the Neon password |
| `NEON_BRANCH` | no | — | Logical Neon branch/env identifier (informational + production guard) |
| `LOAD_MODE` | no | `replace_sources` | `replace_sources` (source-scoped) or `replace_snapshot` (full refresh) |
| `NEON_COPY_BATCH_SIZE` | no | `10000` | Rows per bounded COPY batch |
| `EXPECTED_ROW_COUNT` / `EXPECTED_FRAME_SUM` | no | — | Fixture mode only: expected serving row count / frame sum |
| `ALLOW_PRODUCTION_WRITE` | no | `false` | Must be `true` to publish when `NEON_BRANCH` is `production`/`prod` |
| `DROP_TEMP_VOLUME_ON_SUCCESS` | no | `false` | Opt-in: drop the `v2_temp` UC volume after a successful load (clean-slate rebuild). Uses `UC_CATALOG`/`UC_SCHEMA`/`UC_VOLUME` to locate it |

The Neon **password** is never a job parameter — it is read at runtime from the
Databricks secret scope/key (`NEON_SECRET_SCOPE`/`NEON_SECRET_KEY`).

---

## Testing

```bash
# Unit tests (no AWS, no Spark, no PySpark required)
pytest tests/unit/test_silver_schema.py
pytest tests/unit/test_bronze_reader.py
pytest tests/unit/test_silver_writer.py
pytest tests/unit/test_silver_validator.py
pytest tests/unit/test_gold_schema.py
pytest tests/unit/test_gold_transformer.py
pytest tests/unit/test_gold_validator.py
pytest tests/unit/test_gold_parity.py

# Silver integration test (requires live AWS + Spark)
pytest tests/integration/test_silver_databricks.py -v -s

# Gold V1/V2 parity test (requires the V1 warehouse + a Gold export JSON)
TRAFFIC_DB_NAME=... TRAFFIC_DB_USER=... TRAFFIC_DB_PASSWORD=... \
GOLD_EXPORT_JSON=/path/to/gold_export.json \
pytest tests/integration/test_gold_v1_parity.py -v -s
```

Integration tests are auto-skipped when their required resources
(`AWS_REGION`/`S3_BUCKET`, PySpark, the V1 warehouse env vars, or the Gold
export file) are absent. The unit suite never depends on live Databricks, AWS,
S3, or a local PySpark install.

---

## Gold — trajectory_summary

The first Gold dataset is the trajectory-level `trajectory_summary`, the Spark
implementation of the V1 dbt `intermediate.int_vehicle_trajectory_summary`.
The full contract (grain, 19-column V1→Spark mapping, rounding, invariants,
float tolerance) is in `GOLD_CONTRACT.md`.

### Flow

```
S3 Silver frame Parquet
    ↓  spark.read.parquet  (UC external location — no boto3, no AWS keys)
    ↓  build_trajectory_summary(...)   — native Spark aggregations only
    ↓  S3 Gold Parquet  (gold/pneuma/trajectory_summary/)
    ↓  read-back
    ↓  validate_gold(...)  — strict on real Spark
```

Silver → Spark → Gold is a **direct S3-to-S3** transformation. No UC volume
extraction or temporary data layer is used for Gold.

### Grain and semantics

- Grain: one row per `(source_file, track_id)`. `track_id` is not globally
  unique across source files, so the composite key is the trajectory identity.
- Frame columns are rounded to match V1 staging (coords 6 d.p., kinematics
  4 d.p.) **before** aggregation, so Gold reproduces V1 field-for-field.
- Aggregations use native Spark functions (`groupBy`, `count`, `min`, `max`,
  `avg`, `first` over an ordered window). No Python UDFs.

### Invariants validated (strict, on the persisted Parquet)

1. Schema field names + types match the Gold contract.
2. No nulls in any of the 19 columns.
3. Trajectory key `(source_file, track_id)` is unique.
4. `SUM(frame_count) == COUNT(silver rows)` — frame conservation.
5. `frame_count >= 1`, `start_time_s <= end_time_s`, `duration_s >= 0`,
   `traveled_d_m >= 0`, `min/max speed >= 0`.
6. Read-back row count matches the write count.

### V1/V2 parity

Field-level parity against the V1 dbt `int_vehicle_trajectory_summary` (same
sample) is verified off-cluster by `tests/integration/test_gold_v1_parity.py`
using `gold_parity.compare_trajectory_summaries`. Integer/categorical fields are
compared exactly; floating-point aggregates use a `1e-6` absolute tolerance
(see `GOLD_CONTRACT.md` §7).

| Metric | Expected (sample) |
|---|---|
| Silver frame rows | 1,446,887 |
| Gold trajectories | 922 |
| SUM(frame_count) | 1,446,887 |
| Field mismatches vs V1 | 0 |

### Running the Gold notebook

Same serverless mechanism as Silver. Sync the `v2_cloud/databricks/*` modules to
the UC volume `code/` path, import `notebooks/gold_pipeline.py` into the
workspace, and run on Serverless (via the notebook UI or `databricks jobs
submit` with a serverless environment). The wheel from the Silver setup is
reused — the Gold runtime path is pure standard library.

---

## Code deployment — versioned wheel artifact

The reusable Databricks runtime modules live in the installable package
`src/traffic_data_elt/databricks/` (parser, silver/gold/serving logic,
schemas). They ship inside the `traffic-data-elt` wheel, so notebooks import
`traffic_data_elt.databricks.*` from a versioned artifact — **no UC-volume
source sync, no `sys.path` shim**.

Only orchestration assets stay under `v2_cloud/databricks/` (notebooks, job
definitions, one-time setup SQL).

### Deploy the wheel

```bash
python scripts/deploy_databricks_artifact.py \
    --databricks-profile <profile> \
    --artifact-path /Volumes/<catalog>/<schema>/v2_artifacts/wheels
# prints WHEEL_PATH=<dest>/traffic_data_elt-<version>-py3-none-any.whl
```

Pass the reported `WHEEL_PATH` as a job parameter; each notebook installs that
exact wheel in Cell 0. The wheel is a **deployment artifact** (not deleted per
run). The `v2_temp` volume remains for temporary ZIP/CSV processing only; the
artifact path is separate and configurable.

---

## Serving — S3 Gold → Neon dev → shared dbt marts

The serving layer publishes the Spark Gold `trajectory_summary` into Neon
PostgreSQL and exposes it through the existing shared dbt marts.

### Flow

```
S3 Gold trajectory_summary Parquet   (GOLD_INPUT_PATH — explicit)
    ↓  spark.read.parquet  (UC external location — no boto3, no keys)
    ↓  neon_loader.load_gold_to_neon(...)  — bounded COPY over TLS (toLocalIterator)
    ↓  serving.gold_trajectory_summary__staging_<run_id>  (staged + validated)
    ↓  publish per LOAD_MODE:
    ↓    replace_sources (default) → source-scoped DELETE + INSERT (one tx)
    ↓    replace_snapshot (explicit) → TRUNCATE + INSERT (one tx)
    ↓  serving.gold_trajectory_summary   (Neon, configured branch)
    ↓  dbt marts (shared): fct_vehicle_trajectories (view), dim_vehicle_type
```

Silver → Spark → Gold → Neon is direct; no extra durable layer. The heavy
computation stays in Spark. Neon holds compact relational serving data only
(no Bronze, no Silver frame-level rows). dbt owns the semantic marts.

### Neon environments and safety

- Targets the configured Neon branch (`NEON_BRANCH`). Production writes require
  an explicit `ALLOW_PRODUCTION_WRITE=true`, so a stray target cannot be
  published by accident.
- Control-plane operations use the `neon` CLI with `NEON_API_KEY` (see
  `.devcontainer/SETUP.md`). The API key is **not** a database password.
- The data-plane connection uses `NEON_DB_*` (`sslmode=require`). The password
  is supplied to the Databricks job via a **configurable** secret scope/key
  (`NEON_SECRET_SCOPE` / `NEON_SECRET_KEY`, default `v2-neon` / `db-password`) —
  never a widget, YAML, notebook, or Git.
- Target correctness (the configured `NEON_DB_HOST` belongs to `NEON_BRANCH`) is
  verified **before deployment** by `scripts/validate_neon_target.py` against
  the Neon control plane — not by a hardcoded endpoint substring in the notebook.

### Loader / publish (`neon_loader.py`)

- `load_gold_to_neon(gold_df, conninfo, run_id, load_mode=...)` streams rows
  with `toLocalIterator()` and bounded `COPY` batches (configurable
  `copy_batch_size`; no full `collect()`), stages into a run-scoped table,
  validates it (invariants always; fixture counts only when supplied), then
  publishes per `load_mode`:
  - **`replace_sources`** (default): source-scoped `DELETE ... WHERE source_file
    IN (staged sources)` + `INSERT`, one transaction. New source files are
    preserved; reprocessing a source replaces only its rows; reruns are
    idempotent. Takes only `ROW EXCLUSIVE` locks (MVCC readers unaffected).
  - **`replace_snapshot`** (explicit): `TRUNCATE + INSERT`, one transaction —
    full refresh. `TRUNCATE` takes an `ACCESS EXCLUSIVE` lock (not lock-free);
    reserved for explicit full refreshes.
- A failed staging load leaves the current serving table intact; staging is
  cleaned only after a successful publish. Single-writer assumption documented
  in the module.
- The serving contract is `schemas/serving_schema.py` (19 columns, composite
  PRIMARY KEY on `(source_file, track_id)`, no speculative indexes).

### dbt V2 target

The shared `dbt/traffic_dwh` project adds V2 targets named `v2_<neon-branch>`
(e.g. `v2_dev`). V2 detection uses the `is_v2_target()` macro (target name
starts with `v2_`), not a hardcoded branch list. V2 does **not** run
`stg_*`/`int_*`; its source is `serving.gold_trajectory_summary`. A target-aware
**ephemeral** adapter, `int_trajectory_summary_source`, feeds the shared marts
from either the V1 intermediate model (V1) or the serving source (V2) without
creating a redundant Neon view. `fct_vehicle_trajectories` is a **view** under
V2 (the serving table already holds the rows) and a table under V1.

Exact V2 commands (with `NEON_DB_*` exported and `DBT_PROFILES_DIR` set):

```bash
dbt build --target v2_dev --select int_trajectory_summary_source+ source:v2_serving
dbt docs generate --target v2_dev
```

---

## Implemented

- Full multi-CSV Bronze → Silver → Gold → Neon pipeline (every archive CSV
  reaches Silver; multiple `source_file` values reach Gold).
- Full V2 Airflow orchestration DAG (`v2_cloud/airflow/dags/`) with programmatic
  UC volume / wheel / notebook bootstrap.
- Full ~15.76 GB production archive processing (resumable ranged-multipart
  Bronze ingestion; Databricks serverless Silver/Gold).
- Neon serving load with source-scoped publish and measured storage metrics.

## Out of scope (future work)

- Additional Gold datasets: `traffic_metrics`, `vehicle_type_metrics`, time
  aggregates, area aggregates
- CI-generated Neon branches
- Classic Databricks clusters / `DATABRICKS_CLUSTER_ID` (serverless only)
