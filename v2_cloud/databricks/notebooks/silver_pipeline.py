# Databricks notebook source
# MAGIC %md
# MAGIC # V2 Silver Pipeline — pNEUMA Bronze ZIP → Silver Parquet
# MAGIC
# MAGIC **Execution model:** Databricks Serverless Compute
# MAGIC
# MAGIC **Flow:**
# MAGIC ```
# MAGIC S3 Bronze ZIP
# MAGIC     ↓  download to UC managed volume  (/Volumes/<catalog>/<schema>/v2_temp/runs/<run_id>/source/)
# MAGIC     ↓  unzip → pnemas.csv             (/Volumes/<catalog>/<schema>/v2_temp/runs/<run_id>/extracted/)
# MAGIC     ↓  PneumaExtractor.extract_from_lines(...)
# MAGIC     ↓  Spark DataFrame (explicit schema)
# MAGIC     ↓  S3 Silver Parquet
# MAGIC     ↓  validation (schema, types, row count, coordinates, V1 parity)
# MAGIC     ↓  cleanup — delete run dir from UC volume
# MAGIC ```
# MAGIC
# MAGIC **Validation modes:**
# MAGIC - production: invariants only (row_count > 0, schema, coordinates, ...)
# MAGIC - fixture/integration: pass `EXPECTED_FRAME_ROWS` to additionally assert
# MAGIC   the known sample counts (e.g. the pNEUMA sample fixture in
# MAGIC   `tests/fixtures/pneuma_sample_expectations.toml`).

# COMMAND ----------
# MAGIC %md ## 0. Install the versioned wheel
# MAGIC
# MAGIC Install the deployed `traffic-data-elt` wheel (see
# MAGIC `scripts/deploy_databricks_artifact.py`). `WHEEL_PATH` is a job parameter.
# MAGIC
# MAGIC ### `--no-deps` rationale
# MAGIC The Silver runtime path (`PneumaExtractor` + logging) uses only the
# MAGIC Python standard library.  pandas / boto3 are already present on the
# MAGIC serverless runtime.  Installing with `--no-deps` avoids re-resolving
# MAGIC (and possibly downgrading) the runtime's pre-installed packages.

# COMMAND ----------

# Install the deployed, versioned wheel WITHOUT dependencies — the Silver code
# path is pure stdlib and the serverless runtime already provides pandas/boto3.
# WHEEL_PATH is a job parameter (see scripts/deploy_databricks_artifact.py).
dbutils.widgets.text("WHEEL_PATH", "")
_wheel = dbutils.widgets.get("WHEEL_PATH") or \
    "/Volumes/workspace/default/v2_artifacts/wheels/traffic_data_elt-latest-py3-none-any.whl"
%pip install --no-deps {_wheel}

# COMMAND ----------

# Restart the Python interpreter so the freshly installed package is importable.
dbutils.library.restartPython()

# COMMAND ----------
# MAGIC %md ## 1. Configuration
# MAGIC
# MAGIC AWS credentials are resolved via the standard boto3 provider chain
# MAGIC (IAM role, environment, or Databricks Secrets).  Do NOT hardcode them.
# MAGIC
# MAGIC Reference secrets via `dbutils.secrets.get(scope, key)`:
# MAGIC ```python
# MAGIC s3_bucket = dbutils.secrets.get(scope="v2-config", key="s3-bucket")
# MAGIC ```

# COMMAND ----------

import os
import uuid

# Runtime modules are imported from the installed `traffic_data_elt` wheel
# (traffic_data_elt.databricks.*). No UC-volume source sync / sys.path shim.
# S3 access uses the Unity Catalog external-location credential (no boto3
# creds, no AWS_REGION needed on this compute).


def _cfg(name: str, default: str = "") -> str:
    """Read config from a notebook widget, then env var, then default.

    Widgets let a Jobs API run pass parameters; env vars support interactive
    or databricks-connect runs.  Secrets should be used for anything sensitive
    (this pipeline needs only non-secret bucket/region values).
    """
    try:
        val = dbutils.widgets.get(name)  # noqa: F821 - dbutils is injected
        if val:
            return val
    except Exception:
        pass
    return os.environ.get(name, default)


# ── S3 bucket (required; provided as a job parameter) ─────────────────────────
s3_bucket = _cfg("S3_BUCKET", "")
assert s3_bucket, "S3_BUCKET must be provided as a job parameter (no default)."

# ── Bronze source (REQUIRED, explicit — no /test/ default) ────────────────────
bronze_key = _cfg("BRONZE_KEY", "")
assert bronze_key, "BRONZE_KEY is required (S3 object key of the Bronze ZIP)."

# ── Silver output (REQUIRED, explicit — no /test/ default) ────────────────────
silver_s3_path = _cfg("SILVER_OUTPUT_PATH", "")
assert silver_s3_path, "SILVER_OUTPUT_PATH is required (full s3:// path)."

# ── Unity Catalog managed volume (temporary working storage) ─────────────────
uc_catalog = _cfg("UC_CATALOG", "workspace")
uc_schema  = _cfg("UC_SCHEMA",  "default")
uc_volume  = _cfg("UC_VOLUME",  "v2_temp")

# ── Silver run identifier (passed by the orchestrator so Airflow knows the run
# prefix it must promote; falls back to a short UUID for interactive/legacy runs).
# This same id is used for the UC volume run directory AND stamped on the
# SilverWriteResult, so the run prefix, the working dir, and the result agree.
_silver_run_id_param = _cfg("SILVER_RUN_ID", "")
run_id = _silver_run_id_param or str(uuid.uuid4())[:8]  # short, readable

# Derived volume base path.
volume_base_path = f"/Volumes/{uc_catalog}/{uc_schema}/{uc_volume}"

# ── Fixture-vs-production validation ──────────────────────────────────────────
# In integration/fixture mode the caller passes EXPECTED_FRAME_ROWS; in
# production it is omitted and only invariants (row_count > 0, schema, ...) hold.
_exp_frames = _cfg("EXPECTED_FRAME_ROWS", "")
expected_frame_rows = int(_exp_frames) if _exp_frames else None
fixture_mode = expected_frame_rows is not None

print(f"run_id:          {run_id}")
print(f"validation:      {'fixture' if fixture_mode else 'production (invariants only)'}")
print(f"bronze_key:      {bronze_key}")
print(f"silver_s3_path:  {silver_s3_path}")
print(f"uc_volume:       {volume_base_path}")

# COMMAND ----------
# MAGIC %md ## 2. Create UC volume run directory and download Bronze ZIP

# COMMAND ----------

from traffic_data_elt.databricks.bronze_reader import download_and_extract, dbutils_copy_fn

# On serverless compute boto3 has no credentials.  Use dbutils.fs, which reads
# S3 through the Unity Catalog external-location credential for this bucket.
archive = download_and_extract(
    bucket=s3_bucket,
    bronze_key=bronze_key,
    volume_base_path=volume_base_path,
    run_id=run_id,
    copy_fn=dbutils_copy_fn(dbutils),  # noqa: F821 - dbutils injected by Databricks
)

print(f"run directory:       {archive.run_dir}")
print(f"ZIP downloaded to:   {archive.local_zip_path}")
print(f"extraction:          {'REUSED prior extraction' if archive.reused_extraction else 'EXTRACTED fresh'}")
print(f"extract_dir:         {archive.extract_dir}")
print(f"CSV members found:   {archive.csv_count}")
for _p in archive.extracted_csv_paths:
    print(f"  - {_p.name}  ({_p.stat().st_size:,} bytes)")

# COMMAND ----------
# MAGIC %md ## 3. Parse CSV and write Silver Parquet

# COMMAND ----------

from traffic_data_elt.databricks.silver_writer import (
    _APPROX_COMPRESSED_BYTES_PER_ROW,
    MAX_RECORDS_PER_FILE,
    write_silver,
)

# ── Parquet sizing inputs ─────────────────────────────────────────────────────
# APPROX_TOTAL_ROWS drives the deterministic repartition MERGE so the many small
# per-CSV partitions collapse into ~256 MB objects. It is REQUIRED for correct
# sizing (AQE adaptive configs are LOCKED on Serverless and cannot be set, so
# there is no AQE-coalesce fallback). If the widget/env is not set, we ESTIMATE
# it from the extracted source CSV byte sizes rather than defaulting to 0 (which
# would skip the sized merge). pNEUMA source is wide-format; empirically the
# extracted archive is ~97.9 GB of CSV for ~1.66B frame rows → ~59 source bytes
# per frame (measured on run r5f01c7dce6: 97,948,434,313 bytes / 1,657,948,131
# rows). An earlier ~9 B/frame guess overshot the row estimate ~6.6x and made
# 446 partitions of ~90 MB instead of ~68 of ~256 MB. The estimate only needs to
# be within ~2x to pick a sane partition count; an explicit APPROX_TOTAL_ROWS
# widget always overrides it (set it to 1657948131 to pin sizing exactly).
_APPROX_SOURCE_BYTES_PER_FRAME = 59

_approx_total_rows_param = _cfg("APPROX_TOTAL_ROWS", "")
if _approx_total_rows_param:
    approx_total_rows = int(_approx_total_rows_param)
    print(f"approx_total_rows:    {approx_total_rows:,} (from APPROX_TOTAL_ROWS)")
else:
    _total_source_bytes = sum(p.stat().st_size for p in archive.extracted_csv_paths)
    approx_total_rows = _total_source_bytes // _APPROX_SOURCE_BYTES_PER_FRAME
    print(
        f"approx_total_rows:    {approx_total_rows:,} "
        f"(estimated from {_total_source_bytes:,} source bytes "
        f"/ ~{_APPROX_SOURCE_BYTES_PER_FRAME} B per frame; "
        f"set APPROX_TOTAL_ROWS to override)"
    )

_approx_bytes_param = _cfg("APPROX_BYTES_PER_ROW", "")
approx_bytes_per_row = (
    int(_approx_bytes_param) if _approx_bytes_param else _APPROX_COMPRESSED_BYTES_PER_ROW
)

result = write_silver(
    spark=spark,
    csv_paths=archive.extracted_csv_paths,  # ALL CSVs → executor-parallel parse
    bronze_key=bronze_key,
    silver_s3_path=silver_s3_path,
    run_id=run_id,
    approx_total_rows=approx_total_rows,
    approx_compressed_bytes_per_row=approx_bytes_per_row,
    # max_records_per_file intentionally omitted → derived from bytes/row.
)

print(f"status:               {result.status}")
print(f"run_id:               {result.run_id}")
print(f"logical vehicles:     {result.logical_vehicle_count:,}")
print(f"frame rows written:   {result.frame_row_count:,}")
print(f"rejected records:     {result.rejected_record_count:,}")
print(f"silver path:          {result.silver_path}")
print(f"elapsed:              {(result.end_time - result.start_time).total_seconds():.1f}s")

if result.status != "success":
    raise RuntimeError(
        f"Silver write failed: {result.error}\n"
        f"Temporary files retained for diagnosis at: {archive.run_dir}"
    )

# ── Invariant: parser must produce rows ───────────────────────────────────────
if result.frame_row_count <= 0:
    raise RuntimeError(
        f"Silver produced 0 frame rows — STOP.\n"
        f"Temporary files retained: {archive.run_dir}"
    )

# ── Fixture parity pre-check (integration mode only) ──────────────────────────
if fixture_mode and result.frame_row_count != expected_frame_rows:
    raise RuntimeError(
        f"FIXTURE PARITY FAILURE: expected {expected_frame_rows:,} frame rows, "
        f"got {result.frame_row_count:,} "
        f"(delta: {result.frame_row_count - expected_frame_rows:+,}).\n"
        f"Diagnose: ZIP member integrity, encoding, newline handling, "
        f"parser invocation. Temporary files retained: {archive.run_dir}"
    )

print("✓ Silver row-count checks passed")

# COMMAND ----------
# MAGIC %md ## 4. Validate Silver output (strict)
# MAGIC
# MAGIC All checks must pass before cleanup is authorised.
# MAGIC Failures halt the pipeline — temporary files are retained for diagnosis.

# COMMAND ----------

from traffic_data_elt.databricks.silver_validator import validate_silver

# ── Data-quality gate: max tolerated fraction of row-value failures ───────────
# Row-value checks (speed bounds, coordinate bounds, negative speed) no longer
# fail per-row; their rows are quarantined to _failed/ and the run fails only
# when failed_fraction > SILVER_MAX_REJECT_FRACTION. Structural checks stay
# hard. Default 0.01 (1%).
max_reject_fraction = float(_cfg("SILVER_MAX_REJECT_FRACTION", "0.01"))

# expected_row_count is None in production → validator enforces invariants only.
# expected_source_file_count is ALWAYS the archive CSV member count; Invariant C
# is now the union-distinct source_file count over passing+failed rows, so a
# dropped source CSV still fails validation → no promotion.
validation = validate_silver(
    spark=spark,
    silver_path=silver_s3_path,
    expected_row_count=expected_frame_rows,
    expected_source_file_count=archive.csv_count,
    max_reject_fraction=max_reject_fraction,
)

print(validation.summary())

# ── Surface the three-way-split accounting (passing / failed / diagnostics) ───
print("-" * 65)
print("Silver three-way split")
print("-" * 65)
print(f"  passing_row_count:    {validation.passing_row_count:,}")
print(f"  failed_row_count:     {validation.failed_row_count:,}")
print(f"  total_parsed_rows:    {validation.total_parsed_rows:,}")
print(f"  failed_fraction:      {validation.failed_fraction * 100:.4f}%")
print(f"  max_reject_fraction:  {validation.max_reject_fraction * 100:.4f}%")
print(f"  speed_over_count:     {validation.speed_over_count:,}")
print(f"  coord_oob_count:      {validation.coord_oob_count:,}")
print(f"  negative_speed_count: {validation.negative_speed_count:,}")
print(f"  suspicious_row_count: {validation.suspicious_row_count:,}")
print(f"  bad_vehicle_type_count: {validation.bad_vehicle_type_count:,}")
print(f"  passing_split_path:   {validation.passing_split_path}  (Gold reads this)")
print(f"  failed_split_path:    {validation.failed_split_path}")
print(f"  diagnostics_split_path: {validation.diagnostics_split_path}")

if not validation.passed:
    raise RuntimeError(
        f"Silver validation FAILED — temporary files retained for diagnosis.\n"
        f"  run directory:   {archive.run_dir}\n"
        f"  extracted CSVs:  {len(archive.extracted_csv_paths)}\n"
        f"  Bronze ZIP:      {archive.local_zip_path}\n"
        f"Failed checks:\n"
        + "\n".join(f"  ✗ {c}" for c in validation.failed_checks)
    )

print("✓ All Silver validation checks passed")

# COMMAND ----------
# MAGIC %md ## 5. Cleanup UC volume run directory
# MAGIC
# MAGIC Runs only after validation passes — the cell above raises on failure.
# MAGIC
# MAGIC Note: `archive.cleanup()` removes the per-run ZIP and run directory but
# MAGIC deliberately RETAINS the shared `extracted/<archive>/` directory, so a
# MAGIC rerun can reuse a proven-complete extraction instead of re-extracting.
# MAGIC That shared extraction is dropped only when the whole pipeline succeeds
# MAGIC and the orchestrator tears down the `v2_temp` volume.

# COMMAND ----------

archive.cleanup()

print(f"✓ Temporary run directory removed: {archive.run_dir}")
print(f"  Shared extraction retained: {archive.extract_dir}")
print(f"  Persistent Bronze:  s3://{s3_bucket}/{bronze_key}")
print(f"  Persistent Silver (passing, Gold reads): {validation.passing_split_path}")
print(f"  Silver run container:                    {silver_s3_path}")

# COMMAND ----------
# MAGIC %md ## 6. Observability summary

# COMMAND ----------

elapsed_total = (result.end_time - result.start_time).total_seconds()

print("=" * 65)
print("V2 SILVER PIPELINE — COMPLETE")
print("=" * 65)
print(f"  run_id:               {run_id}")
print(f"  bronze_key:           {bronze_key}")
print(f"  zip_member:           {archive.zip_member}")
print(f"  uc_run_dir:           {archive.run_dir}")
print(f"  archive_csv_count:    {archive.csv_count}")
print(f"  reused_extraction:    {archive.reused_extraction}")
print(f"  logical vehicles:     {result.logical_vehicle_count:,}")
print(f"  silver frame rows:    {result.frame_row_count:,}")
print(f"  distinct source_files:{validation.distinct_source_files:,}")
print(f"  rejected records:     {result.rejected_record_count:,}")
print(f"  output files:         {result.output_file_count}")
print(f"  silver run path:       {result.silver_path}")
print(f"  parquet compression:  snappy")
print(f"  approx_total_rows:    {approx_total_rows:,}")
print(f"  approx_bytes_per_row: {approx_bytes_per_row}")
print(f"  target_partitions:    {result.target_partitions}")
print(f"  max records/file:     {MAX_RECORDS_PER_FILE}")
print(f"  parse + write time:   {elapsed_total:.1f}s")
print(f"  validation:           {'PASSED' if validation.passed else 'FAILED'}")
print(f"  cleanup:              {'done' if archive.is_cleaned_up else 'pending'}")
print("=" * 65)
