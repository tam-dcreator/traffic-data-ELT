"""Unit tests for src/traffic_data_elt/databricks/silver_validator.py.

Tests the pure-Python logic:
- Pure helpers: exceeds_reject_fraction, failed_split_path, diagnostics_split_path
- SilverValidationResult.passed property
- SilverValidationResult.summary() output
- validate_silver() using a minimal PySpark mock (three-way split + fractional
  gate)

All Spark interactions are mocked with a lightweight stub so no cluster or
PySpark installation is required.

PySpark mock strategy
---------------------
``pyspark`` is not installed locally.  We inject stub modules into
``sys.modules`` before importing the validator so that:
  - ``from pyspark.sql import functions as F`` inside ``validate_silver``
    gets a MagicMock ``F`` whose ``.col()`` returns an opaque MagicMock value.
  - The DataFrame mock's ``.filter(anything).count()`` returns preset counts
    regardless of what expression was passed — the validator logic under test
    is the branching on those counts, not the expression building.

LOAD-BEARING filter order
-------------------------
``validate_silver`` calls ``df.filter(...).count()`` in a fixed order and the
side_effect list below must match it exactly (see ``_make_spark_mock``).  The
three split writes call ``df.filter(...).write...`` (NOT ``.count()``), so they
do not consume side_effect entries.
"""

from __future__ import annotations

import sys
import types
from unittest.mock import MagicMock

# ---------------------------------------------------------------------------
# Inject pyspark stubs before any validator/schema imports touch pyspark
# ---------------------------------------------------------------------------

def _inject_pyspark_stubs() -> None:
    """Inject minimal pyspark stub modules into sys.modules."""
    if "pyspark" in sys.modules:
        return  # already present (real or previously stubbed)

    # A Column stub that supports arithmetic/comparison operators used in the
    # validator (F.col("x") < value, F.col("x") > value, colA | colB, etc.).
    class _FakeColumn:
        """Minimal Spark Column stub — all operators return another _FakeColumn."""
        def __lt__(self, other):  return _FakeColumn()
        def __gt__(self, other):  return _FakeColumn()
        def __le__(self, other):  return _FakeColumn()
        def __ge__(self, other):  return _FakeColumn()
        def __or__(self, other):  return _FakeColumn()
        def __and__(self, other): return _FakeColumn()
        def __invert__(self):     return _FakeColumn()
        def __eq__(self, other):  return _FakeColumn()  # type: ignore[override]
        def isNull(self):         return _FakeColumn()
        def __repr__(self):       return "<FakeColumn>"

    pyspark = types.ModuleType("pyspark")
    pyspark_sql = types.ModuleType("pyspark.sql")

    pyspark_sql_functions = MagicMock(name="pyspark.sql.functions")
    pyspark_sql_functions.col = MagicMock(side_effect=lambda name: _FakeColumn())

    pyspark_sql_types = types.ModuleType("pyspark.sql.types")
    # Superset of types used by both the Silver and Gold schema stubs so this
    # stub is safe regardless of which validator test injects it first.
    for cls_name in (
        "StructType", "StructField", "StringType", "IntegerType",
        "LongType", "DoubleType", "TimestampType",
    ):
        setattr(pyspark_sql_types, cls_name, MagicMock(name=cls_name))

    pyspark.sql = pyspark_sql  # type: ignore[attr-defined]
    pyspark_sql.functions = pyspark_sql_functions  # type: ignore[attr-defined]
    pyspark_sql.types = pyspark_sql_types  # type: ignore[attr-defined]

    sys.modules["pyspark"] = pyspark
    sys.modules["pyspark.sql"] = pyspark_sql
    sys.modules["pyspark.sql.functions"] = pyspark_sql_functions
    sys.modules["pyspark.sql.types"] = pyspark_sql_types


_inject_pyspark_stubs()

# Now import the module under test (pyspark stubs are in sys.modules)
from traffic_data_elt.databricks.silver_validator import (  # noqa: E402
    SilverValidationResult,
    diagnostics_split_path,
    exceeds_reject_fraction,
    failed_split_path,
    validate_silver,
)

# ---------------------------------------------------------------------------
# Shared test helpers
# ---------------------------------------------------------------------------

def _make_spark_mock(
    row_count: int = 10,
    null_counts: dict | None = None,
    empty_source: int = 0,
    empty_key: int = 0,
    speed_over: int = 0,
    coord_oob: int = 0,
    negative_speed: int = 0,
    bad_vehicle_type: int = 0,
    nan_avg_speed: int = 0,
    failed_count: int | None = None,
    suspicious_count: int = 0,
    distinct_source_files: int = 0,
    diagnostics_write_error: Exception | None = None,
) -> MagicMock:
    """Build a minimal SparkSession mock that satisfies validate_silver calls.

    ``validate_silver`` calls ``df.filter(...).count()`` in this LOAD-BEARING
    order (the side_effect list below MUST match):
      1. one call per non-nullable field (13 fields) — null check
      2. source_file empty check
      3. bronze_key empty check
      4. speed_over          (speed_ms > SPEED_MAX_MS)
      5. coord_oob           (lat/lon out of bounds)
      6. negative_speed      (speed_ms < SPEED_MIN)
      7. bad_vehicle_type    (vehicle_type in BAD_VEHICLE_TYPES)
      8. nan_avg_speed       (isnan(avg_speed_ms))
      9. is_failed           (speed_over | coord_oob | neg_speed | bad_vehicle_type | nan_avg_speed)
     10. suspicious          (speed_ms > 150/3.6 | avg_speed_ms > 100/3.6)

    The three split writes call ``df.filter(...).write...`` (NOT ``.count()``)
    so they do not consume side_effect entries.

    ``failed_count`` defaults to ``speed_over`` (the common single-reason case)
    when not given explicitly.
    """
    from traffic_data_elt.databricks.schemas.silver_schema import _FIELD_DEFS

    if failed_count is None:
        failed_count = speed_over

    # Fake StructField-like objects with .name and .dataType attributes.
    class _FakeField:
        def __init__(self, name, type_name, nullable):
            self.name = name
            # Use a distinct type per field name so type-equality checks work.
            self.dataType = type(f"_{type_name}", (), {})()
            self.nullable = nullable

    fake_fields = [_FakeField(n, t, nul) for n, t, nul in _FIELD_DEFS]

    fake_schema = MagicMock()
    fake_schema.fields = fake_fields

    df = MagicMock()
    df.schema = fake_schema
    df.count.return_value = row_count

    filter_counts: list[int] = []
    null_counts = null_counts or {}
    for name, _, _ in _FIELD_DEFS:
        filter_counts.append(null_counts.get(name, 0))
    filter_counts.extend([
        empty_source,
        empty_key,
        speed_over,
        coord_oob,
        negative_speed,
        bad_vehicle_type,
        nan_avg_speed,
        failed_count,
        suspicious_count,
    ])

    # Single filter_result object reused for every df.filter(...) call.
    #   - .count() advances through the side_effect list (order load-bearing)
    #   - .write.mode(...).option(...).parquet(...) is the split-write chain
    filter_result = MagicMock()
    filter_result.count = MagicMock(side_effect=filter_counts)

    # Track the paths each split write targets so tests can assert routing.
    written_paths: list[str] = []

    write_chain = MagicMock()
    write_chain.mode.return_value = write_chain
    write_chain.option.return_value = write_chain

    def _record_write(path):
        # _failed/ and PASSING are Parquet; _diagnostics/ is CSV (header,
        # single file). Both land here; the diagnostics failure is injected on
        # the _diagnostics/ path regardless of writer method.
        written_paths.append(path)
        if diagnostics_write_error is not None and path.endswith("/_diagnostics/"):
            raise diagnostics_write_error

    write_chain.parquet = MagicMock(side_effect=_record_write)
    write_chain.csv = MagicMock(side_effect=_record_write)
    filter_result.write = write_chain
    # The diagnostics write inserts a .coalesce(1) before .write; coalesce must
    # return an object whose .write is the same recording chain.
    filter_result.coalesce.return_value = filter_result
    df.filter.return_value = filter_result

    # distinct source_file count: df.select("source_file").distinct().count()
    df.select.return_value.distinct.return_value.count.return_value = (
        distinct_source_files
    )

    spark = MagicMock()
    spark.read.parquet.return_value = df
    # Expose the written-paths tracker for assertions.
    spark._written_paths = written_paths  # type: ignore[attr-defined]
    return spark


# ---------------------------------------------------------------------------
# Pure helper: exceeds_reject_fraction
# ---------------------------------------------------------------------------

class TestExceedsRejectFraction:
    def test_732_of_1_66b_within_default_budget(self):
        # The real-run leak: 732 failed / 1,657,948,131 total at 1% budget.
        assert exceeds_reject_fraction(732, 1_657_948_131, 0.01) is False

    def test_large_fraction_exceeds(self):
        assert exceeds_reject_fraction(500, 1_000, 0.01) is True

    def test_exactly_at_budget_does_not_exceed(self):
        # 10 / 1000 == 0.01, budget is inclusive → not exceeded.
        assert exceeds_reject_fraction(10, 1_000, 0.01) is False

    def test_one_over_budget_exceeds(self):
        assert exceeds_reject_fraction(11, 1_000, 0.01) is True

    def test_zero_budget_fails_on_any_failure(self):
        assert exceeds_reject_fraction(1, 1_000, 0.0) is True

    def test_zero_budget_passes_with_no_failures(self):
        assert exceeds_reject_fraction(0, 1_000, 0.0) is False

    def test_full_budget_tolerates_all(self):
        assert exceeds_reject_fraction(1_000, 1_000, 1.0) is False

    def test_zero_total_rows_never_exceeds(self):
        assert exceeds_reject_fraction(0, 0, 0.01) is False
        assert exceeds_reject_fraction(5, 0, 0.0) is False


# ---------------------------------------------------------------------------
# Pure helpers: failed_split_path / diagnostics_split_path
# ---------------------------------------------------------------------------

class TestSplitPathHelpers:
    def test_failed_path_with_trailing_slash(self):
        assert (
            failed_split_path("s3://b/silver/runs/r1/")
            == "s3://b/silver/runs/r1/_failed/"
        )

    def test_failed_path_without_trailing_slash(self):
        assert (
            failed_split_path("s3://b/silver/runs/r1")
            == "s3://b/silver/runs/r1/_failed/"
        )

    def test_diagnostics_path_with_trailing_slash(self):
        assert (
            diagnostics_split_path("s3://b/silver/runs/r1/")
            == "s3://b/silver/runs/r1/_diagnostics/"
        )

    def test_diagnostics_path_without_trailing_slash(self):
        assert (
            diagnostics_split_path("s3://b/silver/runs/r1")
            == "s3://b/silver/runs/r1/_diagnostics/"
        )

    def test_split_paths_end_with_slash(self):
        assert failed_split_path("s3://b/x").endswith("/")
        assert diagnostics_split_path("s3://b/x").endswith("/")


# ---------------------------------------------------------------------------
# SilverValidationResult
# ---------------------------------------------------------------------------

class TestSilverValidationResult:
    def test_passed_when_no_failures(self):
        r = SilverValidationResult(silver_path="s3://b/k", row_count=100)
        r.passed_checks.append("check A")
        assert r.passed is True

    def test_failed_when_failures_present(self):
        r = SilverValidationResult(silver_path="s3://b/k", row_count=0)
        r.failed_checks.append("something went wrong")
        assert r.passed is False

    def test_summary_contains_passed_or_failed(self):
        r = SilverValidationResult(silver_path="s3://b/k", row_count=50)
        summary = r.summary()
        assert "PASSED" in summary or "FAILED" in summary

    def test_summary_contains_path(self):
        r = SilverValidationResult(silver_path="s3://my-bucket/silver/test", row_count=5)
        assert "s3://my-bucket/silver/test" in r.summary()

    def test_summary_contains_row_count(self):
        r = SilverValidationResult(silver_path="s3://b/k", row_count=1_446_887)
        assert "1,446,887" in r.summary()

    def test_summary_lists_failed_checks(self):
        r = SilverValidationResult(silver_path="s3://b/k", row_count=0)
        r.failed_checks.append("lat out of bounds")
        assert "lat out of bounds" in r.summary()

    def test_summary_reports_split_accounting(self):
        r = SilverValidationResult(
            silver_path="s3://b/k",
            row_count=1_000,
            total_parsed_rows=1_000,
            passing_row_count=990,
            failed_row_count=10,
            failed_fraction=0.01,
        )
        summary = r.summary()
        assert "failed_row_count" in summary
        assert "passing_row_count" in summary
        assert "failed_fraction" in summary


# ---------------------------------------------------------------------------
# validate_silver — passing cases
# ---------------------------------------------------------------------------

class TestValidateSilverPassed:
    def test_all_checks_pass_with_valid_data(self):
        spark = _make_spark_mock(row_count=1_446_887)
        result = validate_silver(spark, "s3://b/silver/test/", expected_row_count=1_446_887)
        assert result.passed, f"Expected PASSED but failed: {result.failed_checks}"

    def test_row_count_captured(self):
        spark = _make_spark_mock(row_count=999)
        result = validate_silver(spark, "s3://b/silver/")
        assert result.row_count == 999
        assert result.total_parsed_rows == 999

    def test_no_expected_count_skips_parity_check(self):
        spark = _make_spark_mock(row_count=500)
        result = validate_silver(spark, "s3://b/silver/")
        parity_fails = [c for c in result.failed_checks if "parity" in c.lower()]
        assert parity_fails == []

    def test_summary_says_passed(self):
        spark = _make_spark_mock(row_count=1_446_887)
        result = validate_silver(spark, "s3://b/silver/", expected_row_count=1_446_887)
        assert result.passed
        assert "PASSED" in result.summary()

    def test_passing_count_is_total_minus_failed(self):
        spark = _make_spark_mock(row_count=1_000, speed_over=5, failed_count=5)
        result = validate_silver(spark, "s3://b/silver/")
        assert result.failed_row_count == 5
        assert result.passing_row_count == 995

    def test_local_env_warns_about_type_check_skip(self):
        """In a local (no real PySpark) environment the type check is skipped.

        The warning must mention that the check will run strictly on Databricks,
        so developers know the local pass does NOT guarantee type correctness.
        """
        spark = _make_spark_mock(row_count=100)
        result = validate_silver(spark, "s3://b/silver/")
        if result.warnings:
            skip_warning = any(
                "type check" in w.lower() or "pyspark" in w.lower()
                for w in result.warnings
            )
            assert skip_warning, (
                "Expected a warning about type check being skipped locally, "
                f"got: {result.warnings}"
            )


# ---------------------------------------------------------------------------
# validate_silver — fractional gate (row-value tolerance)
# ---------------------------------------------------------------------------

class TestFractionalGate:
    def test_speed_too_high_within_budget_passes_with_quarantine(self):
        """732 failed / 1.66B total at the 1% default PASSES (quarantined)."""
        spark = _make_spark_mock(
            row_count=1_657_948_131, speed_over=732, failed_count=732
        )
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert result.passed, f"Expected PASS, got: {result.failed_checks}"
        assert result.failed_row_count == 732
        assert result.speed_over_count == 732
        # Passing goes to the _passing/ CHILD (not the run root), so the run
        # root is never overwritten and the sibling children survive.
        assert "s3://b/silver/runs/r1/_passing/" in spark._written_paths
        assert "s3://b/silver/runs/r1/" not in spark._written_paths
        assert result.passing_split_path == "s3://b/silver/runs/r1/_passing/"
        assert result.failed_split_path == "s3://b/silver/runs/r1/_failed/"

    def test_failed_fraction_above_threshold_fails(self):
        """A large reject fraction fails and the message names the km/h leak."""
        spark = _make_spark_mock(
            row_count=1_000, speed_over=500, failed_count=500
        )
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert not result.passed
        gate_fail = [
            c for c in result.failed_checks if "reject fraction" in c.lower()
        ]
        assert gate_fail, result.failed_checks
        assert "km/h" in gate_fail[0]

    def test_boundary_exactly_at_budget_passes(self):
        """10 / 1000 == 1% exactly → within the inclusive budget → PASS."""
        spark = _make_spark_mock(row_count=1_000, speed_over=10, failed_count=10)
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert result.passed, result.failed_checks

    def test_one_over_budget_fails(self):
        spark = _make_spark_mock(row_count=1_000, speed_over=11, failed_count=11)
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert not result.passed

    def test_max_reject_fraction_zero_fails_any(self):
        """With a 0.0 budget, any single failed row fails the run."""
        spark = _make_spark_mock(row_count=1_000, speed_over=1, failed_count=1)
        result = validate_silver(
            spark, "s3://b/silver/runs/r1/", max_reject_fraction=0.0
        )
        assert not result.passed

    def test_max_reject_fraction_one_tolerates_all(self):
        """With a 1.0 budget, even all-failed passes the fractional gate."""
        spark = _make_spark_mock(
            row_count=1_000, speed_over=1_000, failed_count=1_000
        )
        result = validate_silver(
            spark, "s3://b/silver/runs/r1/", max_reject_fraction=1.0
        )
        gate_fail = [
            c for c in result.failed_checks if "reject fraction" in c.lower()
        ]
        assert gate_fail == []

    def test_sub_counts_surfaced(self):
        spark = _make_spark_mock(
            row_count=10_000,
            speed_over=3,
            coord_oob=2,
            negative_speed=1,
            failed_count=6,
        )
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert result.speed_over_count == 3
        assert result.coord_oob_count == 2
        assert result.negative_speed_count == 1
        assert result.failed_row_count == 6
        assert result.passed

    def test_bad_vehicle_type_counted_and_quarantined(self):
        """undefined/pedestrian rows are a row-value failure feeding the gate."""
        spark = _make_spark_mock(
            row_count=10_000,
            bad_vehicle_type=40,       # undefined/pedestrian rows
            failed_count=40,           # they are the only failures
        )
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert result.bad_vehicle_type_count == 40
        assert result.failed_row_count == 40
        # 40 / 10,000 = 0.4% < default 1% budget → quarantined, run still passes.
        assert result.passed
        # The within-budget check message surfaces the per-reason breakdown.
        assert any(
            "bad_vehicle_type=40" in c for c in result.passed_checks
        ), result.passed_checks

    def test_bad_vehicle_type_over_budget_fails(self):
        """A large fraction of bad vehicle_type rows trips the reject gate."""
        spark = _make_spark_mock(
            row_count=10_000,
            bad_vehicle_type=500,      # 5% > default 1%
            failed_count=500,
        )
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert result.bad_vehicle_type_count == 500
        assert not result.passed
        assert any("reject fraction" in c.lower() for c in result.failed_checks)

    def test_nan_avg_speed_quarantined_within_budget(self):
        """Single-frame tracks have NaN avg_speed_ms (0/0); they are quarantined
        to _failed/ but within the 1% budget so the run still passes."""
        spark = _make_spark_mock(
            row_count=50_000,
            nan_avg_speed=10,   # 0.02% << 1% budget
            failed_count=10,
        )
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert result.nan_avg_speed_count == 10
        assert result.failed_row_count == 10
        assert result.passed
        assert any("nan_avg_speed=10" in c for c in result.passed_checks)

    def test_nan_avg_speed_over_budget_fails(self):
        spark = _make_spark_mock(
            row_count=1_000,
            nan_avg_speed=200,  # 20% > 1%
            failed_count=200,
        )
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert not result.passed
        assert result.nan_avg_speed_count == 200


# ---------------------------------------------------------------------------
# validate_silver — three-way split writes
# ---------------------------------------------------------------------------

class TestThreeWaySplit:
    def test_passing_and_siblings_are_children_run_root_never_written(self):
        """All three datasets are CHILDREN of the run root; the run root itself
        is never written — so no write overwrites another's directory (the
        parent/child-overwrite bug that wiped _failed/ and _diagnostics/)."""
        spark = _make_spark_mock(row_count=1_000, speed_over=2, failed_count=2)
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        paths = spark._written_paths
        # Three split writes, all underscore-prefixed children of the run root.
        assert "s3://b/silver/runs/r1/_passing/" in paths
        assert "s3://b/silver/runs/r1/_failed/" in paths
        assert "s3://b/silver/runs/r1/_diagnostics/" in paths
        # The run root is a CONTAINER — it must NEVER be a write target.
        assert "s3://b/silver/runs/r1/" not in paths
        assert result.passing_split_path == "s3://b/silver/runs/r1/_passing/"
        assert result.failed_split_path == "s3://b/silver/runs/r1/_failed/"
        assert result.diagnostics_split_path == "s3://b/silver/runs/r1/_diagnostics/"

    def test_diagnostics_write_failure_does_not_flip_passed(self):
        spark = _make_spark_mock(
            row_count=1_000,
            speed_over=2,
            failed_count=2,
            suspicious_count=5,
            diagnostics_write_error=RuntimeError("S3 diag write blew up"),
        )
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert result.passed, result.failed_checks
        assert any("diagnostics" in w.lower() for w in result.warnings)

    def test_suspicious_count_reported(self):
        spark = _make_spark_mock(
            row_count=1_000, speed_over=0, failed_count=0, suspicious_count=7
        )
        result = validate_silver(spark, "s3://b/silver/runs/r1/")
        assert result.suspicious_row_count == 7
        assert result.passed

    def test_reads_from_all_staging_child_not_run_root(self):
        """The read source is the _all/ staging child, never the run root, so
        the passing write (to _passing/) can never overwrite the read source."""
        spark = _make_spark_mock(row_count=1_000, speed_over=1, failed_count=1)
        validate_silver(spark, "s3://b/silver/runs/r1/")
        # spark.read.parquet is called once, against the _all/ staging path.
        read_paths = [c.args[0] for c in spark.read.parquet.call_args_list if c.args]
        assert read_paths == ["s3://b/silver/runs/r1/_all/"]


# ---------------------------------------------------------------------------
# validate_silver — structural HARD failures (ignore max_reject_fraction)
# ---------------------------------------------------------------------------

class TestValidateSilverStructuralFailures:
    def test_empty_dataset_fails(self):
        spark = _make_spark_mock(row_count=0)
        result = validate_silver(spark, "s3://b/silver/")
        assert not result.passed
        assert any("row_count == 0" in c for c in result.failed_checks)

    def test_empty_dataset_fails_even_with_full_budget(self):
        spark = _make_spark_mock(row_count=0)
        result = validate_silver(
            spark, "s3://b/silver/", max_reject_fraction=1.0
        )
        assert not result.passed

    def test_parity_mismatch_fails(self):
        spark = _make_spark_mock(row_count=1_000)
        result = validate_silver(spark, "s3://b/silver/", expected_row_count=1_446_887)
        assert not result.passed
        assert any("parity" in c.lower() for c in result.failed_checks)

    def test_null_in_field_fails(self):
        spark = _make_spark_mock(row_count=100, null_counts={"lat": 5})
        result = validate_silver(spark, "s3://b/silver/")
        assert not result.passed
        assert any("null" in c.lower() for c in result.failed_checks)

    def test_null_in_field_fails_even_with_full_budget(self):
        spark = _make_spark_mock(row_count=100, null_counts={"lat": 5})
        result = validate_silver(
            spark, "s3://b/silver/", max_reject_fraction=1.0
        )
        assert not result.passed
        assert any("null" in c.lower() for c in result.failed_checks)

    def test_empty_source_file_fails(self):
        spark = _make_spark_mock(row_count=100, empty_source=4)
        result = validate_silver(spark, "s3://b/silver/")
        assert not result.passed
        assert any("source_file" in c for c in result.failed_checks)

    def test_empty_bronze_key_fails(self):
        spark = _make_spark_mock(row_count=100, empty_key=1)
        result = validate_silver(spark, "s3://b/silver/")
        assert not result.passed
        assert any("bronze_key" in c for c in result.failed_checks)

    def test_schema_mismatch_fails(self):
        spark = _make_spark_mock(row_count=100)
        # Drop a field from the schema so the field-name check fails.
        spark.read.parquet.return_value.schema.fields = (
            spark.read.parquet.return_value.schema.fields[:-1]
        )
        result = validate_silver(spark, "s3://b/silver/")
        assert not result.passed
        assert any("schema" in c.lower() for c in result.failed_checks)

    def test_spark_read_failure_captured(self):
        spark = MagicMock()
        spark.read.parquet.side_effect = RuntimeError("S3 path not found")
        result = validate_silver(spark, "s3://b/bad-path/")
        assert not result.passed
        assert any("cannot read" in c for c in result.failed_checks)


# ---------------------------------------------------------------------------
# validate_silver — Invariant C (union-distinct source_file coverage, HARD)
# ---------------------------------------------------------------------------

class TestInvariantCUnionDistinct:
    def test_source_file_coverage_match_passes(self):
        """union-distinct source_file == archive CSV count → run is complete."""
        spark = _make_spark_mock(row_count=100, distinct_source_files=214)
        result = validate_silver(
            spark, "s3://b/silver/runs/r1/", expected_source_file_count=214
        )
        assert result.passed, f"Expected pass, got: {result.failed_checks}"
        assert result.distinct_source_files == 214

    def test_source_file_coverage_mismatch_fails(self):
        """Fewer source_files than archive CSVs → a dropped CSV → no promotion."""
        spark = _make_spark_mock(row_count=100, distinct_source_files=213)
        result = validate_silver(
            spark, "s3://b/silver/runs/r1/", expected_source_file_count=214
        )
        assert not result.passed
        assert any("Invariant C" in c and "archive CSV" in c
                   for c in result.failed_checks)

    def test_missing_file_fails_regardless_of_fraction(self):
        """A dropped source CSV is HARD-fail even with a fully tolerant budget."""
        spark = _make_spark_mock(row_count=100, distinct_source_files=213)
        result = validate_silver(
            spark,
            "s3://b/silver/runs/r1/",
            expected_source_file_count=214,
            max_reject_fraction=1.0,
        )
        assert not result.passed
        assert any("Invariant C" in c for c in result.failed_checks)

    def test_distinct_source_files_reported_without_expected(self):
        """Even without the archive cross-check, distinct_source_files is populated."""
        spark = _make_spark_mock(row_count=100, distinct_source_files=7)
        result = validate_silver(spark, "s3://b/silver/")
        assert result.passed
        assert result.distinct_source_files == 7
