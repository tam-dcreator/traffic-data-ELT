"""Silver output validator for V2 Databricks processing.

Validates the written Silver Parquet dataset before:
- Signalling pipeline success.
- Authorising temporary file cleanup.

Three-way Silver split
-----------------------
``validate_silver`` no longer fails the run outright on individual bad rows.
Instead it partitions the written dataset into three physical outputs under the
run prefix and applies a *fractional* gate:

``PASSING`` (``runs/<run_id>/`` — the run prefix itself)
    The authoritative dataset Gold reads.  The run prefix is **rewritten** to
    contain only rows that pass every row-value check.

``_failed/`` (``runs/<run_id>/_failed/``)
    Quarantine for rows failing any row-value check (speed over the m/s bound,
    coordinate out of bounds, negative speed).  Retained for inspection.

``_diagnostics/`` (``runs/<run_id>/_diagnostics/``)
    Non-authoritative copy of all failed rows **plus** passing-but-suspicious
    rows (see the suspicious band below), written as **CSV** (header,
    uncompressed, single file) for easy later manual evaluation — openable in a
    spreadsheet without a Parquet reader. A write failure here never flips
    ``.passed`` — diagnostics are best-effort.

Underscore-prefix keystone
---------------------------
``_failed/`` and ``_diagnostics/`` are **underscore-prefixed siblings** under
the run prefix.  Both Spark's Hadoop input-path filter (``^[._]``) and pyarrow's
dataset discovery (``selector_ignore_prefixes=['.', '_']``) skip such paths by
default.  Therefore the run prefix read back by Gold's ``spark.read.parquet``
and by the DAG's pyarrow metadata read sees **only** the PASSING rows — no
change to ``gold_pipeline.py`` or the DAG read helpers is required.  PASSING
*is* the Gold-read run prefix by construction.

Structural-hard vs row-value-tolerated
---------------------------------------
Structural checks stay **hard** (any failure fails the run regardless of the
fraction): readability, ``row_count > 0``, schema field names + types, V1/V2
parity, nulls in non-nullable fields, ``source_file`` populated, ``bronze_key``
populated, and Invariant C (union-distinct ``source_file`` coverage).

Row-value checks are **tolerated**: speed over :data:`SPEED_MAX_MS`,
coordinate out of bounds, and negative speed no longer fail per-row.  Their
rows are quarantined to ``_failed/`` and the run fails only when the aggregate
``failed_fraction = failed_row_count / total_parsed_rows`` exceeds
``max_reject_fraction`` (default 0.01 via the ``SILVER_MAX_REJECT_FRACTION``
knob plumbed by the DAG).

Invariant C (union form)
------------------------
``distinct_source_files`` is counted over the **full** dataset before the split
(PASSING UNION FAILED).  It is compared to ``expected_source_file_count`` (the
archive CSV member count) as a hard check — a dropped source CSV still fails
the run regardless of the reject fraction.

Suspicious band
---------------
Rows are flagged *suspicious* (passing but worth inspecting) when
``speed_ms > HIGH_SPEED_INSPECT_KMH / _KMH_TO_MS`` **or**
``avg_speed_ms > HIGH_AVG_SPEED_INSPECT_KMH / _KMH_TO_MS``.  Suspicious rows
that pass the row-value checks remain in PASSING and are additionally copied to
``_diagnostics/`` for inspection; they do not affect ``.passed``.

Cost note
---------
The split runs inside ``validate_silver`` and costs one extra full write of the
passing data (the run prefix is rewritten to passing-only), plus the two
underscore-sibling writes.

Usage
-----
Obtain a ``SilverValidationResult`` via :func:`validate_silver`.
Check ``.passed`` before calling :meth:`~bronze_reader.BronzeArchive.cleanup`.

The validator raises ``SilverValidationError`` only for fatal configuration
problems.  Individual check failures are captured in ``failed_checks`` and
reported via ``.passed``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from traffic_data_elt.utils import get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = get_logger(__name__)

# ---------------------------------------------------------------------------
# Suspicious-band thresholds (diagnostics only — do NOT fail the run)
# ---------------------------------------------------------------------------
# Rows above these human-readable km/h thresholds are copied to _diagnostics/
# for inspection even when they pass the hard m/s row-value bound. Kept as a
# local km/h→m/s copy so this module stays decoupled from silver_writer.
HIGH_SPEED_INSPECT_KMH: float = 150.0
HIGH_AVG_SPEED_INSPECT_KMH: float = 100.0
_KMH_TO_MS: float = 3.6

# vehicle_type values that are NOT valid analytic traffic classes and must be
# quarantined to _failed/ (never reach the passing Silver dataset / Gold).
# Matched case-insensitively (the column is lowercased upstream). These are
# tolerated row-value failures, counted toward the reject-fraction gate.
BAD_VEHICLE_TYPES: tuple[str, ...] = ("undefined", "pedestrian")


class SilverValidationError(RuntimeError):
    """Raised for fatal configuration or framework errors during validation."""


def _delete_prefix(spark, path: str) -> None:
    """Recursively delete an S3/DBFS *path* prefix (best-effort, Serverless-safe).

    Tries, in order:
      1. ``dbutils.fs.rm(path, recurse=True)`` — the notebook injects a global
         ``dbutils``; this is the normal Serverless path.
      2. The JVM Hadoop FileSystem via ``spark._jvm`` — available on classic
         (non-Connect) clusters as a fallback.
    Raises the last error if neither mechanism is available, so the caller can
    record a non-fatal warning. Never used for the authoritative passing data —
    only to reclaim the redundant ``_all/`` staging copy after the split.
    """
    # 1. dbutils (injected as a notebook global; not importable as a module).
    dbutils = globals().get("dbutils")
    if dbutils is not None:
        dbutils.fs.rm(path, recurse=True)
        return
    try:  # Databricks notebooks also expose dbutils via IPython user NS.
        import IPython  # type: ignore

        ip = IPython.get_ipython()
        if ip is not None and "dbutils" in ip.user_ns:
            ip.user_ns["dbutils"].fs.rm(path, recurse=True)
            return
    except Exception as exc:  # noqa: BLE001 - fall through to the JVM FS path
        log.debug("dbutils-via-IPython delete unavailable: %s", exc)
    # 2. JVM Hadoop FS fallback (classic clusters only; absent on Connect).
    jvm = getattr(spark, "_jvm", None)
    jsc = getattr(spark, "_jsc", None)
    if jvm is not None and jsc is not None:
        hpath = jvm.org.apache.hadoop.fs.Path(path)
        fs = hpath.getFileSystem(jsc.hadoopConfiguration())
        fs.delete(hpath, True)
        return
    raise RuntimeError(
        "no filesystem delete mechanism available (no dbutils, no JVM FS)"
    )


# ---------------------------------------------------------------------------
# Pure, Spark-free helpers (unit-tested directly)
# ---------------------------------------------------------------------------

def exceeds_reject_fraction(
    failed_count: int, total_rows: int, max_reject_fraction: float
) -> bool:
    """Return True when the failed-row fraction strictly exceeds the budget.

    - ``total_rows == 0`` → ``False`` (no rows, nothing to reject).
    - ``max_reject_fraction == 0.0`` → any failed row exceeds the budget.
    - ``max_reject_fraction == 1.0`` → tolerates everything (never exceeds).
    - Exactly at budget → ``False`` (budget is inclusive; only strictly-over
      fails).
    """
    if total_rows <= 0:
        return False
    return (failed_count / total_rows) > max_reject_fraction


def staging_split_path(run_root: str) -> str:
    """Return the ``_all/`` staging child under the run root.

    ``write_silver`` writes the full parsed dataset here; ``validate_silver``
    reads from here — NOT from the run root — so the passing write never
    overwrites the directory it reads from. Always ends with ``/``.
    """
    return f"{run_root.rstrip('/')}/_all/"


def passing_split_path(run_root: str) -> str:
    """Return the ``_passing/`` child path under the run root.

    The authoritative passing dataset Gold reads. A CHILD of the run root, so
    writing it cannot overwrite the sibling ``_failed/`` / ``_diagnostics/`` /
    ``_all/`` children — this is the fix for the parent/child-overwrite bug
    where overwriting the run root wiped its own children's data files.
    Always ends with ``/``.
    """
    return f"{run_root.rstrip('/')}/_passing/"


def failed_split_path(run_root: str) -> str:
    """Return the ``_failed/`` child path under the run root.

    Strips a trailing ``/`` from ``run_root`` then appends ``/_failed/``.
    The return value always ends with ``/``.
    """
    return f"{run_root.rstrip('/')}/_failed/"


def diagnostics_split_path(run_root: str) -> str:
    """Return the ``_diagnostics/`` child path under the run root.

    Strips a trailing ``/`` from ``run_root`` then appends ``/_diagnostics/``.
    The return value always ends with ``/``.
    """
    return f"{run_root.rstrip('/')}/_diagnostics/"


@dataclass
class SilverValidationResult:
    """Outcome of all Silver validation checks."""

    silver_path: str
    row_count: int
    distinct_source_files: int = 0
    passed_checks: list[str] = field(default_factory=list)
    failed_checks: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    # Three-way-split accounting.
    passing_row_count: int = 0
    failed_row_count: int = 0
    total_parsed_rows: int = 0
    failed_fraction: float = 0.0
    max_reject_fraction: float = 0.01
    speed_over_count: int = 0
    coord_oob_count: int = 0
    negative_speed_count: int = 0
    bad_vehicle_type_count: int = 0
    nan_avg_speed_count: int = 0
    suspicious_row_count: int = 0
    passing_split_path: str | None = None
    failed_split_path: str | None = None
    diagnostics_split_path: str | None = None

    @property
    def passed(self) -> bool:
        """True when no checks failed."""
        return len(self.failed_checks) == 0

    def summary(self) -> str:
        lines = [
            f"Silver validation: {'PASSED' if self.passed else 'FAILED'}",
            f"  path:                 {self.silver_path}",
            f"  row_count:            {self.row_count:,}",
            f"  distinct_source_files: {self.distinct_source_files:,}",
            f"  total_parsed_rows:    {self.total_parsed_rows:,}",
            f"  passing_row_count:    {self.passing_row_count:,}",
            f"  failed_row_count:     {self.failed_row_count:,}",
            f"  failed_fraction:      {self.failed_fraction * 100:.4f}%",
            f"  max_reject_fraction:  {self.max_reject_fraction * 100:.4f}%",
            f"  speed_over_count:     {self.speed_over_count:,}",
            f"  coord_oob_count:      {self.coord_oob_count:,}",
            f"  negative_speed_count: {self.negative_speed_count:,}",
            f"  bad_vehicle_type_count: {self.bad_vehicle_type_count:,}",
            f"  nan_avg_speed_count:   {self.nan_avg_speed_count:,}",
            f"  suspicious_row_count: {self.suspicious_row_count:,}",
            f"  passing_split_path:   {self.passing_split_path}",
            f"  failed_split_path:    {self.failed_split_path}",
            f"  diagnostics_split_path: {self.diagnostics_split_path}",
            f"  passed:               {len(self.passed_checks)}",
            f"  failed:               {len(self.failed_checks)}",
        ]
        for msg in self.failed_checks:
            lines.append(f"  FAIL  {msg}")
        for msg in self.warnings:
            lines.append(f"  WARN  {msg}")
        return "\n".join(lines)


def validate_silver(
    spark: SparkSession,
    silver_path: str,
    *,
    expected_row_count: int | None = None,
    expected_source_file_count: int | None = None,
    max_reject_fraction: float = 0.01,
) -> SilverValidationResult:
    """Run all Silver validation checks, split the dataset, and return a result.

    Structural checks (readability, row_count, schema, parity, non-nullable
    nulls, ``source_file``/``bronze_key`` populated, Invariant C) are **hard**:
    any failure fails the run.  Row-value checks (speed over the m/s bound,
    coordinate bounds, negative speed) are **tolerated**: their rows are
    quarantined to ``_failed/`` and the run fails only when the aggregate
    ``failed_fraction`` exceeds ``max_reject_fraction``.

    Parameters
    ----------
    spark:
        Active SparkSession.
    silver_path:
        Full S3 path to the Silver Parquet run ROOT (``runs/<run_id>/``), used
        as a CONTAINER only. The full parsed dataset is read from the ``_all/``
        staging child (written by ``write_silver``); the split datasets are
        written to sibling children ``_passing/`` (authoritative, Gold reads
        it), ``_failed/``, and ``_diagnostics/``. Nothing is written to the run
        root itself, so no write overwrites another split's directory (the
        parent/child-overwrite bug that wiped ``_failed/``/``_diagnostics/``).
    expected_row_count:
        When supplied, the total parsed row count (PASSING UNION FAILED, before
        the split) is compared against this value for V1/V2 parity.  A mismatch
        is a hard failure.
    expected_source_file_count:
        When supplied, the number of distinct ``source_file`` values over the
        full dataset (PASSING UNION FAILED) is compared against the archive CSV
        member count — Invariant C, union form.  A mismatch is a hard failure.
    max_reject_fraction:
        Maximum tolerated fraction of row-value failures.  Default 0.01 (1%).
        ``0.0`` fails on any failed row; ``1.0`` tolerates all.

    Returns
    -------
    SilverValidationResult
        Contains all check outcomes and split accounting.  Check ``.passed``
        before cleanup.

    Raises
    ------
    SilverValidationError
        Only for fatal framework errors (e.g. Spark unavailable).
    """
    from traffic_data_elt.databricks.schemas.silver_schema import (
        LAT_MAX,
        LAT_MIN,
        LON_MAX,
        LON_MIN,
        SILVER_FIELD_NAMES,
        SILVER_NON_NULLABLE_FIELDS,
        SPEED_MAX_MS,
        SPEED_MIN,
        get_silver_schema,
    )

    result = SilverValidationResult(
        silver_path=silver_path,
        row_count=0,
        max_reject_fraction=max_reject_fraction,
    )

    # The run root is a container: read the full parsed dataset from the _all/
    # staging child, never from the root itself. The passing write targets the
    # _passing/ child, so it can never overwrite the directory df reads from.
    _staging_path = staging_split_path(silver_path)

    # ── 1. Read back Silver Parquet (STRUCTURAL / HARD) ─────────────────────
    try:
        df = spark.read.parquet(_staging_path)
    except Exception as exc:  # noqa: BLE001
        result.failed_checks.append(
            f"cannot read Silver Parquet at {_staging_path}: {exc}"
        )
        log.error("Silver read-back failed: %s", exc)
        return result  # cannot proceed with further checks

    result.passed_checks.append("Silver Parquet is readable")

    # ── 2. Row count > 0 (STRUCTURAL / HARD) ────────────────────────────────
    row_count = df.count()
    result.row_count = row_count
    result.total_parsed_rows = row_count

    if row_count > 0:
        result.passed_checks.append(f"row_count > 0 (actual: {row_count:,})")
    else:
        result.failed_checks.append("row_count == 0 — Silver dataset is empty")
        return result  # no point running further checks on an empty dataset

    # ── 3. V1/V2 parity check (STRUCTURAL / HARD) ───────────────────────────
    # Parity compares against the full parsed row count (PASSING UNION FAILED).
    if expected_row_count is not None:
        if row_count == expected_row_count:
            result.passed_checks.append(
                f"V1/V2 parity: row_count matches expected {expected_row_count:,}"
            )
        else:
            result.failed_checks.append(
                f"V1/V2 parity FAILED: expected {expected_row_count:,} rows, "
                f"got {row_count:,} (delta: {row_count - expected_row_count:+,})"
            )
            log.error(
                "PARITY FAILURE: expected=%d actual=%d delta=%d",
                expected_row_count,
                row_count,
                row_count - expected_row_count,
            )

    # ── 4. Schema check (STRUCTURAL / HARD) ─────────────────────────────────
    actual_field_names = [f.name for f in df.schema.fields]
    if actual_field_names == SILVER_FIELD_NAMES:
        result.passed_checks.append("schema field names match Silver contract")
    else:
        missing = set(SILVER_FIELD_NAMES) - set(actual_field_names)
        extra = set(actual_field_names) - set(SILVER_FIELD_NAMES)
        result.failed_checks.append(
            f"schema mismatch — missing: {sorted(missing)}, extra: {sorted(extra)}"
        )

    # Type check per field.
    # - On real Databricks (pyspark available): any type mismatch is a FAILURE.
    # - In local unit tests (pyspark absent or stubbed): block is best-effort
    #   and skipped with a warning when the schema cannot be fully resolved.
    _pyspark_available = True
    try:
        from pyspark.sql import functions as F
    except ModuleNotFoundError:
        _pyspark_available = False

    if _pyspark_available:
        try:
            silver_schema = get_silver_schema()
            schema_type_map = {f.name: f.dataType for f in silver_schema.fields}
            actual_type_map = {f.name: f.dataType for f in df.schema.fields}
            type_mismatches: list[str] = []
            for name in SILVER_FIELD_NAMES:
                if name not in actual_type_map:
                    continue  # already caught by field-name check above
                if name not in schema_type_map:
                    # Schema stub incomplete — only happens when pyspark types
                    # are stubbed out (should not occur in real Spark execution).
                    result.warnings.append(
                        f"schema_type_map missing key '{name}' — type check skipped for this field"
                    )
                    continue
                expected_type = schema_type_map[name]
                actual_type = actual_type_map[name]
                if type(expected_type) is not type(actual_type):
                    type_mismatches.append(
                        f"{name}: expected {type(expected_type).__name__}, "
                        f"got {type(actual_type).__name__}"
                    )
            if type_mismatches:
                result.failed_checks.append(f"field type mismatches: {type_mismatches}")
            else:
                result.passed_checks.append("all field types match Silver schema")
        except Exception as exc:  # noqa: BLE001
            # On real Spark this should not happen.  Capture as failure so it
            # is visible in the validation report rather than silently skipped.
            result.failed_checks.append(
                f"schema type check raised an unexpected error: {exc}"
            )
            log.error("schema type check failed unexpectedly: %s", exc)
    else:
        result.warnings.append(
            "pyspark not installed locally — field type check skipped "
            "(will run strictly on real Databricks execution)"
        )

    # ── 5. Null checks on non-nullable fields (STRUCTURAL / HARD) ───────────
    if not _pyspark_available:
        result.failed_checks.append(
            "pyspark unavailable locally — cannot execute data quality checks. "
            "Run on Databricks for full validation."
        )
        log.error("pyspark unavailable: data checks skipped")
        return result

    null_violations: list[str] = []
    non_nullable = SILVER_NON_NULLABLE_FIELDS
    for col_name in non_nullable:
        if col_name not in actual_field_names:
            continue
        null_count = df.filter(F.col(col_name).isNull()).count()
        if null_count > 0:
            null_violations.append(f"{col_name}: {null_count:,} nulls")

    if null_violations:
        result.failed_checks.append(f"null violations: {null_violations}")
    else:
        result.passed_checks.append("no nulls in non-nullable fields")

    # ── 6. source_file populated (STRUCTURAL / HARD) ────────────────────────
    empty_source = df.filter(
        F.col("source_file").isNull() | (F.col("source_file") == "")
    ).count()
    if empty_source == 0:
        result.passed_checks.append("source_file is populated on all rows")
    else:
        result.failed_checks.append(
            f"source_file is null or empty on {empty_source:,} rows"
        )

    # ── 7. bronze_key populated (STRUCTURAL / HARD) ─────────────────────────
    empty_key = df.filter(
        F.col("bronze_key").isNull() | (F.col("bronze_key") == "")
    ).count()
    if empty_key == 0:
        result.passed_checks.append("bronze_key is populated on all rows")
    else:
        result.failed_checks.append(
            f"bronze_key is null or empty on {empty_key:,} rows"
        )

    # ── 8. Row-value predicates (TOLERATED — quarantined, not per-row fail) ──
    # speed_over: a km/h value leaked into the m/s column (or a genuine outlier)
    # coord_oob:  latitude/longitude outside the Athens study-area bounding box
    # neg_speed:  impossible negative speed
    speed_over = F.col("speed_ms") > SPEED_MAX_MS
    coord_oob = (
        (F.col("lat") < LAT_MIN)
        | (F.col("lat") > LAT_MAX)
        | (F.col("lon") < LON_MIN)
        | (F.col("lon") > LON_MAX)
    )
    neg_speed = F.col("speed_ms") < SPEED_MIN
    # bad_vehicle_type: non-analytic classes that must not reach the passing
    # Silver dataset. vehicle_type is lowercased upstream (Spark Gold / dbt
    # staging both apply trim+lower), so match lowercased literals. 'undefined'
    # and 'pedestrian' are quarantined like any other row-value failure.
    bad_vehicle_type = F.lower(F.trim(F.col("vehicle_type"))).isin(
        *BAD_VEHICLE_TYPES
    )
    # nan_avg_speed: avg_speed_ms is a track-level source field (avg_speed_kmh
    # in the pNEUMA CSV header, divided by 3.6 at the Silver boundary). Unlike
    # per-frame speed_ms, it has no isfinite guard in the parser, so a
    # zero-duration track (all frames share the same timestamp →
    # duration_s = max(ts) - min(ts) = 0) produces avg_speed = distance/0 = NaN
    # in the source instrument. Note: avg_speed = 0 is VALID and must NOT be
    # caught here — a stationary vehicle with positive duration has zero average
    # speed and zero traveled distance, both legitimate. Only NaN (undefined,
    # from a zero denominator) indicates a degenerate single-moment track that
    # must be quarantined. NaN is NOT caught by the not-null check above:
    # Parquet DoubleType can hold IEEE NaN even on a non-nullable column.
    nan_avg_speed = F.isnan(F.col("avg_speed_ms"))
    is_failed = speed_over | coord_oob | neg_speed | bad_vehicle_type | nan_avg_speed

    result.speed_over_count = df.filter(speed_over).count()
    result.coord_oob_count = df.filter(coord_oob).count()
    result.negative_speed_count = df.filter(neg_speed).count()
    result.bad_vehicle_type_count = df.filter(bad_vehicle_type).count()
    result.nan_avg_speed_count = df.filter(nan_avg_speed).count()
    failed_row_count = df.filter(is_failed).count()
    result.failed_row_count = failed_row_count
    result.passing_row_count = row_count - failed_row_count
    result.failed_fraction = (
        failed_row_count / row_count if row_count else 0.0
    )

    # ── 9. Invariant C — union-distinct source_file coverage (HARD) ─────────
    # Counted over the FULL dataset (PASSING UNION FAILED) before the split, so
    # a source CSV dropped entirely still fails here regardless of the reject
    # fraction.
    if expected_source_file_count is not None:
        distinct_source_files = df.select("source_file").distinct().count()
        result.distinct_source_files = int(distinct_source_files)
        if distinct_source_files == expected_source_file_count:
            result.passed_checks.append(
                f"Invariant C (union-distinct over passing+failed): "
                f"{distinct_source_files} distinct source_file(s) "
                f"== archive CSV count {expected_source_file_count}"
            )
        else:
            result.failed_checks.append(
                f"Invariant C FAILED (union-distinct over passing+failed): "
                f"{distinct_source_files} distinct source_file(s) "
                f"!= archive CSV count {expected_source_file_count} "
                f"(delta: {distinct_source_files - expected_source_file_count:+,}) — "
                f"a source CSV was dropped; this run must not be promoted"
            )
    else:
        # Still report distinct source_file count for observability even when the
        # archive cross-check is not requested.
        result.distinct_source_files = int(
            df.select("source_file").distinct().count()
        )

    # ── 10. Suspicious band (diagnostics only — never fails the run) ────────
    suspicious = (
        F.col("speed_ms") > HIGH_SPEED_INSPECT_KMH / _KMH_TO_MS
    ) | (F.col("avg_speed_ms") > HIGH_AVG_SPEED_INSPECT_KMH / _KMH_TO_MS)
    result.suspicious_row_count = df.filter(suspicious).count()

    # ── 11. Write the three-way split (Spark only — no collect) ─────────────
    # All three targets are CHILDREN of the run root (as is the _all/ staging
    # source df reads from), so no write overwrites another's directory. The
    # authoritative passing dataset is _passing/ (Gold reads it), NOT the run
    # root — writing the run root in place would wipe the sibling children.
    _passing_path = passing_split_path(silver_path)
    _failed_path = failed_split_path(silver_path)
    _diag_path = diagnostics_split_path(silver_path)
    result.passing_split_path = _passing_path
    result.failed_split_path = _failed_path
    result.diagnostics_split_path = _diag_path

    # (a) _failed/ — quarantined row-value failures.
    (
        df.filter(is_failed)
        .write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(_failed_path)
    )

    # (b) _diagnostics/ — all failed rows + passing-but-suspicious rows.
    #     Written as CSV (header, uncompressed, single file) for easy manual
    #     evaluation later — openable in a spreadsheet without a Parquet reader.
    #     The diagnostic set is bounded (hundreds to a few thousand rows), so
    #     coalesce(1) is safe here (unlike the billion-row passing dataset) and
    #     yields one readable file instead of scattered part-files.
    #     Best-effort: a failure here is logged and warned, never flips .passed.
    try:
        (
            df.filter(is_failed | suspicious)
            .coalesce(1)
            .write.mode("overwrite")
            .option("header", "true")
            .csv(_diag_path)
        )
    except Exception as exc:  # noqa: BLE001
        result.warnings.append(
            f"diagnostics write to {_diag_path} failed (non-fatal): {exc}"
        )
        log.warning("diagnostics write failed (non-fatal): %s", exc)

    # (c) PASSING — write passing-only rows to the _passing/ CHILD (the
    #     authoritative dataset Gold reads). This targets a child of the run
    #     root, NOT the run root itself, so it cannot overwrite the sibling
    #     _failed/ / _diagnostics/ / _all/ directories.
    (
        df.filter(~is_failed)
        .write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(_passing_path)
    )

    # (d) Clean the _all/ staging child — the parsed dataset has now been split
    #     into _passing/ (+ _failed/ + _diagnostics/), so the full staging copy
    #     is redundant and would otherwise waste ~17 GB per run. Best-effort:
    #     a cleanup failure is a warning, never a validation failure (staging is
    #     underscore-prefixed so Gold/pyarrow ignore it even if it lingers).
    try:
        _delete_prefix(spark, _staging_path)
        log.info("removed _all/ staging after split: %s", _staging_path)
    except Exception as exc:  # noqa: BLE001
        result.warnings.append(
            f"staging cleanup at {_staging_path} failed (non-fatal): {exc}"
        )
        log.warning("staging cleanup failed (non-fatal): %s", exc)

    # ── 12. Fractional gate (the ONLY row-value pass/fail decision) ─────────
    if exceeds_reject_fraction(
        failed_row_count, result.total_parsed_rows, max_reject_fraction
    ):
        result.failed_checks.append(
            f"row-value reject fraction FAILED: {failed_row_count:,} failed "
            f"(speed_over={result.speed_over_count:,}, "
            f"coord_oob={result.coord_oob_count:,}, "
            f"negative_speed={result.negative_speed_count:,}, "
            f"bad_vehicle_type={result.bad_vehicle_type_count:,}, "
            f"nan_avg_speed={result.nan_avg_speed_count:,}) of "
            f"{result.total_parsed_rows:,} parsed rows = "
            f"{result.failed_fraction * 100:.4f}% > "
            f"{max_reject_fraction * 100:.4f}% budget — likely a km/h value "
            f"leaked into the m/s column; quarantined rows at {_failed_path}"
        )
    else:
        result.passed_checks.append(
            f"row-value reject fraction within budget: {failed_row_count:,} failed "
            f"(speed_over={result.speed_over_count:,}, "
            f"coord_oob={result.coord_oob_count:,}, "
            f"negative_speed={result.negative_speed_count:,}, "
            f"bad_vehicle_type={result.bad_vehicle_type_count:,}, "
            f"nan_avg_speed={result.nan_avg_speed_count:,}) of "
            f"{result.total_parsed_rows:,} parsed rows = "
            f"{result.failed_fraction * 100:.4f}% <= "
            f"{max_reject_fraction * 100:.4f}% budget — failing rows quarantined "
            f"to {_failed_path} and copied to {_diag_path}"
        )

    # ── Log summary ──────────────────────────────────────────────────────────
    log.info(result.summary())

    return result
