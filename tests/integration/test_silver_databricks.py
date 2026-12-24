"""Opt-in integration test: V2 Silver pipeline against real S3 and Databricks.

This test is intentionally excluded from the normal unit test run.
It requires:
  - Live AWS credentials (boto3 standard provider chain)
  - A real S3 bucket with the Bronze test ZIP already uploaded:
      bronze/pneuma/test/pnemas-sample.zip
  - A live Databricks cluster accessible via databricks-connect or a
    locally installed PySpark compatible with the cluster runtime.
  - Environment variables:
      AWS_REGION     (or set in v2_cloud/.env)
      S3_BUCKET      (or set in v2_cloud/.env)
      DATABRICKS_HOST / DATABRICKS_TOKEN  (for remote Spark)
      OR a local SparkSession if running with databricks-connect

To run explicitly:
    pytest tests/integration/test_silver_databricks.py -v -s

Do NOT include this file in the normal pytest run via pyproject.toml testpaths.
It will be skipped automatically if required environment variables are absent.

V1/V2 parity target
-------------------
The same pNEUMA CSV sample processed by V1 must produce:
    logical vehicles:   922
    Silver frame rows:  1,446,887
    rejected records:   0
"""

from __future__ import annotations

import os

import pytest

# ---------------------------------------------------------------------------
# Skip guards — no live resources available
# ---------------------------------------------------------------------------

_MISSING_AWS = not (os.environ.get("AWS_REGION") and os.environ.get("S3_BUCKET"))
_MISSING_SPARK = False  # will fail at import if truly absent

try:
    from pyspark.sql import SparkSession  # noqa: F401
except ModuleNotFoundError:
    _MISSING_SPARK = True

_SKIP_REASON = []
if _MISSING_AWS:
    _SKIP_REASON.append("AWS_REGION and S3_BUCKET must be set")
if _MISSING_SPARK:
    _SKIP_REASON.append("pyspark is not installed")

pytestmark = pytest.mark.skipif(
    bool(_SKIP_REASON),
    reason="integration test skipped: " + "; ".join(_SKIP_REASON) if _SKIP_REASON else "",
)

# ---------------------------------------------------------------------------
# Fixture expectations (from the central integration-fixture manifest)
# ---------------------------------------------------------------------------

from tests.fixtures import load_expectations  # noqa: E402

_EXP = load_expectations()
EXPECTED_LOGICAL_VEHICLES = int(_EXP["silver"]["logical_vehicles"])
EXPECTED_FRAME_ROWS = int(_EXP["silver"]["frame_rows"])
EXPECTED_REJECTED = int(_EXP["silver"]["rejected_records"])

# Bronze test key / Silver test suffix are derived from fixture names + the
# `test` layer suffix; still overridable via env for ad-hoc runs.
_SRC_ZIP = _EXP["source"]["bronze_zip_name"]
# `test` environment segment. It is inserted BETWEEN the layer prefix and the
# data prefix (silver/test/pneuma/... , gold/test/pneuma/...), making test
# output a sibling of — never a child of — the production leaf, so a recursive
# production read can never glob the test subtree.
_TEST_ENV = _EXP["layer_suffix"]["test"]

# ---------------------------------------------------------------------------
# Integration test
# ---------------------------------------------------------------------------


def test_silver_pipeline_parity():
    """Full Bronze ZIP → Silver Parquet pipeline with V1 parity check."""
    import os
    import tempfile

    from pyspark.sql import SparkSession

    from traffic_data_elt.config import AwsConfig
    from traffic_data_elt.databricks.bronze_reader import download_and_extract
    from traffic_data_elt.databricks.silver_validator import validate_silver
    from traffic_data_elt.databricks.silver_writer import write_silver

    aws = AwsConfig.from_env()

    bronze_key = os.environ.get(
        "BRONZE_KEY", aws.bronze_key(_SRC_ZIP, env=_TEST_ENV)
    )
    # Write to a run-versioned Silver prefix under the isolated test env, mirroring
    # the production model: the run prefix is the snapshot, validation enforces
    # archive_csv_count == distinct source_file, and Gold would read this exact
    # prefix (not the parent directory).
    import uuid as _uuid
    silver_run_id = "r" + _uuid.uuid4().hex[:10]
    silver_path = aws.silver_run_root(silver_run_id, env=_TEST_ENV) + "/"

    # Build or reuse a local SparkSession (databricks-connect replaces this
    # with a remote session transparently when configured).
    spark = SparkSession.builder.appName("silver_integration_test").getOrCreate()

    archive = None
    try:
        # ── 1. Download and extract Bronze ZIP ──────────────────────────────
        with tempfile.TemporaryDirectory(prefix="traffic_elt_integration_") as tmp:
            archive = download_and_extract(
                bucket=aws.bucket,
                bronze_key=bronze_key,
                tmp_dir=tmp,
                region=aws.region,
            )

            assert archive.csv_count >= 1, "no CSVs extracted from Bronze ZIP"
            for _p in archive.extracted_csv_paths:
                assert _p.exists(), f"extracted CSV not found: {_p}"

            # ── 2. Write Silver (ALL extracted CSVs → one write) ─────────────
            result = write_silver(
                spark=spark,
                csv_paths=archive.extracted_csv_paths,
                bronze_key=bronze_key,
                silver_s3_path=silver_path,
                run_id=silver_run_id,
            )

            assert result.status == "success", f"Silver write failed: {result.error}"
            # Distributed-write evidence: Spark wrote at least one Parquet part
            # file (packed across CSV boundaries via maxRecordsPerFile), and
            # every archive CSV contributed rows.
            assert result.output_file_count >= 1
            assert result.csv_count == archive.csv_count

            # ── 3. V1/V2 parity assertions ───────────────────────────────────
            assert result.logical_vehicle_count == EXPECTED_LOGICAL_VEHICLES, (
                f"Vehicle count mismatch: expected {EXPECTED_LOGICAL_VEHICLES}, "
                f"got {result.logical_vehicle_count}"
            )

            assert result.frame_row_count == EXPECTED_FRAME_ROWS, (
                f"Frame row count mismatch: expected {EXPECTED_FRAME_ROWS:,}, "
                f"got {result.frame_row_count:,} "
                f"(delta: {result.frame_row_count - EXPECTED_FRAME_ROWS:+,}). "
                f"Stop the Silver milestone and diagnose the parser invocation."
            )

            # ── 4. Validate Silver output ────────────────────────────────────
            validation = validate_silver(
                spark=spark,
                silver_path=silver_path,
                expected_row_count=EXPECTED_FRAME_ROWS,
                expected_source_file_count=archive.csv_count,
            )

            assert validation.passed, (
                "Silver validation FAILED:\n" + "\n".join(
                    f"  - {c}" for c in validation.failed_checks
                )
            )

            # ── 5. Cleanup only after validation passes ──────────────────────
            archive.cleanup()
            assert archive.is_cleaned_up

    finally:
        # Safety net: if cleanup was never reached (e.g. assertion failure),
        # log a reminder — do NOT force-clean because the files are diagnostic.
        if archive and not archive.is_cleaned_up:
            import logging
            logging.getLogger(__name__).warning(
                "Integration test did not reach cleanup. "
                "Temporary files remain for diagnosis:\n"
                "  ZIP: %s\n  CSV: %s",
                archive.local_zip_path,
                archive.extracted_csv_path,
            )
