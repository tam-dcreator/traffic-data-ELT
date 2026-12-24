"""Silver writer: pNEUMA CSV → Spark DataFrame → S3 Silver Parquet.

Responsibility
--------------
Convert the locally-extracted pNEUMA CSVs into Silver Parquet on S3 using the
shared ``PneumaExtractor.extract_from_lines`` parser.

Executor-parallel parsing design
---------------------------------
The full pNEUMA archive is 200+ CSVs and >1 billion frame rows — far too large
to parse serially on the driver. The previous implementation looped over the
CSVs in Python **on the Spark driver**, accumulated parsed rows in a bounded
batch list, and called ``spark.createDataFrame`` per batch. Executors did
almost nothing: a single driver thread parsed only 37 of 220 CSVs in >4 hours
before the session crashed, and row accumulation OOM'd the driver.

This writer moves parsing onto Spark **executors** so files parse in parallel,
one CSV per task. The driver's only data-shaped object is a tiny DataFrame
with one row per extracted CSV path (hundreds of rows, not billions)::

    paths_df = spark.createDataFrame([(str(p),) for p in csv_paths], "source_path string")
    paths_df = paths_df.repartition(len(csv_paths), "source_path")
    silver_df = paths_df.mapInArrow(_make_parser(...), schema=get_silver_schema())
    silver_df.write.format("parquet").option("compression", "snappy") \
        .option("maxRecordsPerFile", max_records_per_file).mode("overwrite").save(run_prefix)

Each task opens its assigned whole ``/Volumes/...`` path(s) (never byte-split —
cross-frame inference in the parser needs the whole file), feeds the decoded
lines to the unchanged ``PneumaExtractor.extract_from_lines``, converts each
``PneumaRecord`` to a Silver row, and **yields** bounded ``pyarrow.RecordBatch``
objects. Peak memory per task is O(one file's text + one Arrow batch) — never
O(total rows) and never on the driver. There is **no** global row list and
**no** ``collect()``/``toPandas()`` of the dataset.

Serverless safety
    The distribution primitive is ``DataFrame.mapInArrow`` (GA under Spark
    Connect on the pinned Serverless ``client: "3"`` environment). No RDD APIs
    (``sc.wholeTextFiles``, ``rdd.mapPartitions``) are used — they are
    restricted on Serverless.

Run-versioned output
    Each run writes to an immutable run prefix
    ``silver/pneuma/trajectories/runs/<run_id>/`` (see
    :meth:`AwsConfig.silver_run_root`). The run prefix is the snapshot; nothing
    is written to the canonical ``.../trajectories/`` parent. ``write_silver``
    rejects a ``silver_s3_path`` that does not contain ``/runs/``.

File sizing across CSV boundaries
    ``mapInArrow`` preserves the ~220-CSV input partitioning, and
    ``maxRecordsPerFile`` can only **split** an oversized partition, never
    **merge** small ones — so the one-CSV-per-task parse alone yields ~860 tiny
    objects. The only way to merge small partitions into ~256 MB objects is a
    one-time full shuffle of the ~1.66B rows via a deterministic
    ``repartition(target_partitions)`` sized from ``approx_total_rows`` /
    ``records_per_object``. (AQE coalesce is NOT used: Databricks Serverless
    locks the ``spark.sql.adaptive.*`` configs — setting
    ``advisoryPartitionSizeInBytes`` raises CONFIG_NOT_AVAILABLE / SQLSTATE
    42K0I — so the explicit repartition is the sole, reliable merge mechanism.
    When ``approx_total_rows`` is unknown the caller must still supply an
    estimate; otherwise sizing falls back to ``repartition(n_csv)`` which avoids
    the ~860-tiny-file outcome but does not guarantee ~256 MB objects.) This
    costs shuffle IO once but turns ~860 tiny files into ~68 ~256 MB files
    (user-accepted trade-off).
    Object size targets ~256 MB sized from ~11 compressed bytes/row (measured:
    17 GB / 1,657,948,131 rows) → ``MAX_RECORDS_PER_FILE`` rows/file, applied as
    a write ``.option`` that caps (splits) any still-oversized partition. There
    is **no** fixed ``coalesce(1)`` (that would serialise the write).
    Compression stays snappy. The one-CSV-per-task ``mapInArrow`` parse itself
    is unchanged — the shuffle happens strictly after parsing.

Provenance
    ``bronze_key`` and ``ingested_at`` are stamped on every row.

Observability
    ``SilverWriteResult`` captures per-run totals plus ``output_file_count``
    (the number of Parquet part files Spark wrote) as evidence the write was
    distributed/multi-file rather than one giant object. Counts are derived
    from a single post-write scan of the written Parquet — never by pulling
    rows to the driver.
"""

from __future__ import annotations

import datetime
import math
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from traffic_data_elt.extract.pneuma import PneumaExtractor
from traffic_data_elt.utils import get_logger

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

log = get_logger(__name__)

# ── File-sizing knob ─────────────────────────────────────────────────────────
# 256 MiB target object ÷ ~11 compressed bytes/row → ~24.4M rows per Parquet
# file. The 11 bytes/row is measured from the real run (17 GB /
# 1,657,948,131 rows); the previous 128 was ~12x too high and produced ~860
# tiny objects. Spark packs records across CSV boundaries into files of this
# many rows via maxRecordsPerFile, which caps (splits) oversized partitions;
# merging small partitions up to the target requires the post-parse shuffle in
# write_silver. This exact floor-division value is the writer's default
# file-sizing knob; the bytes/row figure is a configurable write_silver param.
_APPROX_COMPRESSED_BYTES_PER_ROW = 11
_TARGET_OBJECT_MIB = 256
MAX_RECORDS_PER_FILE = (_TARGET_OBJECT_MIB * 1024 * 1024) // _APPROX_COMPRESSED_BYTES_PER_ROW
# → 24_403_223


def records_per_object(
    approx_compressed_bytes_per_row: int,
    target_object_mib: int = _TARGET_OBJECT_MIB,
) -> int:
    """Rows that fit in one ~``target_object_mib`` MiB Parquet object (Spark-free).

    Floor division of the target object size (in bytes) by the measured
    compressed bytes per row. Both arguments must be positive.

    Raises
    ------
    ValueError
        If ``approx_compressed_bytes_per_row`` or ``target_object_mib`` <= 0.
    """
    if approx_compressed_bytes_per_row <= 0:
        raise ValueError(
            "approx_compressed_bytes_per_row must be positive, got "
            f"{approx_compressed_bytes_per_row}"
        )
    if target_object_mib <= 0:
        raise ValueError(f"target_object_mib must be positive, got {target_object_mib}")
    return (target_object_mib * 1024 * 1024) // approx_compressed_bytes_per_row


def target_partition_count(approx_total_rows: int, records_per_object_: int) -> int:
    """Partitions needed to pack ``approx_total_rows`` into ~object-sized chunks.

    ``ceil(approx_total_rows / records_per_object_)``, clamped to at least 1.
    Returns 1 when ``approx_total_rows <= 0`` (no estimate available).
    """
    if approx_total_rows <= 0:
        return 1
    return max(1, math.ceil(approx_total_rows / records_per_object_))

# Number of converted rows buffered before the mapInArrow wrapper yields one
# RecordBatch and releases its Python buffers — bounds per-task executor memory
# independently of a file's total row count.
_ARROW_BATCH_ROWS = 50_000

# km/h → m/s divisor. Silver is the V2 normalisation boundary. The shared
# parser stores the source speed values on the ``*_ms``-named fields of
# ``PneumaRecord`` (the pNEUMA source records speed in km/h); Silver divides by
# this to store true m/s. (Mirrors the V1 dbt staging conversion so V1 and V2
# agree.)
_KMH_TO_MS = 3.6


@dataclass
class SilverWriteResult:
    """Outcome metadata for a completed Silver write."""

    source_csv: str
    bronze_key: str
    silver_path: str
    logical_vehicle_count: int
    frame_row_count: int
    rejected_record_count: int
    ingested_at: datetime.datetime
    start_time: datetime.datetime
    end_time: datetime.datetime
    status: str  # "success" | "failed"
    run_id: str | None = None
    error: str | None = None
    # Number of source CSVs processed.
    csv_count: int = 0
    # Number of Parquet part files Spark wrote to the run prefix — evidence the
    # write was distributed/multi-file, not one giant driver-side object.
    output_file_count: int = 0
    distinct_source_files: int = 0
    # Deterministic repartition target used before the write when
    # approx_total_rows>0 (the merge backstop); 0 when sizing relied on AQE only.
    target_partitions: int = 0


def parse_file_to_rows(
    lines,
    source_file: str,
    *,
    bronze_key: str,
    ingested_at: datetime.datetime,
    row_limit: int = 0,
):
    """Yield Silver row tuples for one whole CSV file (Spark-free).

    This is the per-task seam exercised on every executor and unit-tested
    directly without Spark. It calls the shared parser
    :meth:`PneumaExtractor.extract_from_lines` **unchanged** on *lines* (an
    iterable of decoded text lines for a single file), converts each
    ``PneumaRecord`` to a 13-field Silver row tuple in ``SILVER_FIELD_NAMES``
    order, applies the km/h → m/s conversion, and stamps provenance.

    It is a **generator**: rows are yielded one at a time, so neither the
    driver nor the executor ever builds a list sized by the file's total row
    count.

    Parameters
    ----------
    lines:
        Iterable of decoded text lines for a single CSV file.
    source_file:
        Basename of the CSV — stamped onto every record by the parser.
    bronze_key:
        S3 Bronze object key — stamped onto every Silver row.
    ingested_at:
        UTC timestamp stamped onto every Silver row.
    row_limit:
        Max logical vehicle rows to parse (``0`` = no limit); forwarded to the
        parser. Testing aid.

    Yields
    ------
    tuple
        One 13-field Silver row tuple per frame, in ``SILVER_FIELD_NAMES`` order.
    """
    for record in PneumaExtractor.extract_from_lines(
        source_file, lines, row_limit=row_limit
    ):
        # km/h → m/s on speeds; accelerations are already m/s² and untouched.
        # ``record.avg_speed_ms`` / ``record.speed_ms`` carry the source km/h
        # values (the parser preserves source units); divide to get true m/s.
        yield (
            record.source_file,
            record.track_id,
            record.vehicle_type,
            record.traveled_d_m,
            record.avg_speed_ms / _KMH_TO_MS,
            record.lat,
            record.lon,
            record.speed_ms / _KMH_TO_MS,
            record.lon_acc_ms2,  # already m/s² — never converted
            record.lat_acc_ms2,  # already m/s² — never converted
            record.timestamp_s,
            bronze_key,
            ingested_at,
        )


def _silver_arrow_schema():
    """Build the pyarrow schema matching ``get_silver_schema()`` field order.

    ``ingested_at`` is encoded as ``timestamp('us', tz='UTC')`` — the Arrow
    type Spark ``TimestampType`` binds to under Spark Connect. Requires
    ``pyarrow`` (present on the Serverless runtime); only imported here.
    """
    import pyarrow as pa

    from traffic_data_elt.databricks.schemas.silver_schema import _FIELD_DEFS

    _arrow_map = {
        "StringType": pa.string(),
        "IntegerType": pa.int32(),
        "DoubleType": pa.float64(),
        "TimestampType": pa.timestamp("us", tz="UTC"),
    }
    return pa.schema(
        [pa.field(name, _arrow_map[type_name]) for name, type_name, _ in _FIELD_DEFS]
    )


def _rows_to_record_batch(rows: list[tuple], arrow_schema):
    """Assemble buffered Silver row tuples into a ``pyarrow.RecordBatch``.

    Builds column arrays in ``get_silver_schema()`` field order and binds them
    to *arrow_schema* via ``RecordBatch.from_arrays`` so field order and types
    (including the ``ingested_at`` timestamp) are asserted at assembly time.
    """
    import pyarrow as pa

    n_fields = len(arrow_schema)
    columns = [[row[i] for row in rows] for i in range(n_fields)]
    arrays = [pa.array(columns[i], type=arrow_schema.field(i).type) for i in range(n_fields)]
    return pa.RecordBatch.from_arrays(arrays, schema=arrow_schema)


def _make_parser(
    bronze_key: str,
    ingested_at: datetime.datetime,
    row_limit: int,
):
    """Return the ``mapInArrow`` UDF that parses each task's file paths.

    The returned callable takes an iterator of input ``pyarrow.RecordBatch``es
    (each row = one ``source_path``), opens each whole file, streams it through
    :func:`parse_file_to_rows`, and **yields** output ``RecordBatch``es of at
    most :data:`_ARROW_BATCH_ROWS` rows — releasing buffers between yields so
    per-task memory stays bounded regardless of a file's row count.
    """
    arrow_schema = _silver_arrow_schema()

    def _parse_partition(batch_iter):
        buffer: list[tuple] = []
        for in_batch in batch_iter:
            for source_path in in_batch.column("source_path").to_pylist():
                path = Path(source_path)
                with path.open(encoding="utf-8-sig") as fh:
                    for row in parse_file_to_rows(
                        fh,
                        path.name,
                        bronze_key=bronze_key,
                        ingested_at=ingested_at,
                        row_limit=row_limit,
                    ):
                        buffer.append(row)
                        if len(buffer) >= _ARROW_BATCH_ROWS:
                            yield _rows_to_record_batch(buffer, arrow_schema)
                            buffer = []
        if buffer:
            yield _rows_to_record_batch(buffer, arrow_schema)

    return _parse_partition


def write_silver(
    spark: SparkSession,
    csv_paths: list[Path],
    bronze_key: str,
    silver_s3_path: str,
    *,
    run_id: str | None = None,
    row_limit: int = 0,
    max_records_per_file: int | None = None,
    approx_compressed_bytes_per_row: int = _APPROX_COMPRESSED_BYTES_PER_ROW,
    approx_total_rows: int = 0,
) -> SilverWriteResult:
    """Parse pNEUMA CSVs on Spark executors and write Silver Parquet to S3.

    Executor-parallel, bounded-memory handling
    -------------------------------------------
    The pNEUMA archive contains one CSV per drone/session (200+ files,
    >1 billion frames). ALL of them must reach Silver. This function builds a
    DataFrame of one row per CSV path, repartitions it so paths spread across
    tasks, and parses each whole file inside a ``mapInArrow`` UDF on executors
    — one CSV per task, never byte-split, so the parser's cross-frame inference
    stays intact. The driver only ever holds the ``n_files``-row paths
    DataFrame; row data lives on executors and streams to Parquet. There is no
    global row list and no ``collect()``/``toPandas()`` of the dataset.

    The caller must pass a **run-versioned** ``silver_s3_path`` (e.g.
    ``AwsConfig.silver_run_root(run_id)``) containing ``/runs/``; the canonical
    ``.../trajectories/`` parent is rejected so a partial/failed run cannot
    corrupt the current snapshot.

    Parameters
    ----------
    spark:
        Active SparkSession (Databricks Serverless / Spark Connect).
    csv_paths:
        Non-empty list of extracted CSV paths (e.g.
        ``archive.extracted_csv_paths``). One path → one task.
    bronze_key:
        S3 Bronze object key — stamped onto every Silver row for traceability.
    silver_s3_path:
        Run-versioned S3 path for Silver Parquet output; must contain ``/runs/``.
    run_id:
        Optional run identifier for observability (stamped on result).
    row_limit:
        Maximum number of logical vehicle rows to parse **per CSV**. ``0`` means
        no limit. Used for testing only; forwarded to the parser in each task.
    max_records_per_file:
        Rows per output Parquet object (``spark.sql.files.maxRecordsPerFile``) —
        the cap that *splits* oversized partitions. ``None`` (default) derives
        it from ``approx_compressed_bytes_per_row`` via
        :func:`records_per_object`. Must be positive after derivation.
    approx_compressed_bytes_per_row:
        Measured compressed bytes per Silver row (default
        :data:`_APPROX_COMPRESSED_BYTES_PER_ROW` = 11). Sizes both the derived
        ``max_records_per_file`` and the merge backstop's partition count.
    approx_total_rows:
        Estimated total Silver rows. When > 0, drives the deterministic
        ``repartition(target_partitions)`` merge backstop so ~860 tiny
        partitions coalesce into ~68 ~256 MB objects. When 0, sizing relies on
        AQE coalesce alone (a warning is logged) and the explicit repartition is
        skipped.

    Returns
    -------
    SilverWriteResult
        Metadata capturing counts, path, timing, and status. ``source_csv``
        is a comma-separated list of the source CSV names for observability.
    """
    # ── Input validation (runs before any Spark/pyarrow import so it is
    #    unit-testable without a cluster) ──────────────────────────────────────
    if not csv_paths:
        raise ValueError("write_silver requires at least one CSV path")
    records_per_object_ = records_per_object(approx_compressed_bytes_per_row)
    if max_records_per_file is None:
        max_records_per_file = records_per_object_
    if max_records_per_file <= 0:
        raise ValueError(
            f"max_records_per_file must be positive, got {max_records_per_file}"
        )
    if "/runs/" not in silver_s3_path:
        log.error(
            "silver_s3_path is not a run prefix (missing '/runs/'): %s", silver_s3_path
        )
        raise ValueError(
            "write_silver requires a run-versioned silver_s3_path containing "
            f"'/runs/'; got: {silver_s3_path!r}"
        )

    from pyspark.sql import functions as F

    from traffic_data_elt.databricks.schemas.silver_schema import get_silver_schema

    # The caller passes the run ROOT (container). The full parsed dataset is
    # written to the ``_all/`` staging CHILD, never the run root itself — so the
    # downstream passing write (to the ``_passing/`` child in validate_silver)
    # can never overwrite the run root and wipe its sibling children. This keeps
    # the write_silver caller contract unchanged (still "pass the run prefix").
    staging_path = f"{silver_s3_path.rstrip('/')}/_all/"

    paths = list(csv_paths)
    start_time = datetime.datetime.now(tz=datetime.timezone.utc)
    ingested_at = start_time
    source_csv = ", ".join(p.name for p in paths)
    n_csv = len(paths)

    target_partitions = target_partition_count(approx_total_rows, records_per_object_)
    log.info(
        "silver write starting (executor-parallel): %d source CSV(s) "
        "bronze_key=%s run_id=%s approx_total_rows=%d approx_compressed_bytes_per_row=%d "
        "records_per_object=%d max_records_per_file=%d target_partitions=%d output=%s",
        n_csv,
        bronze_key,
        run_id,
        approx_total_rows,
        approx_compressed_bytes_per_row,
        records_per_object_,
        max_records_per_file,
        target_partitions,
        silver_s3_path,
    )

    silver_schema = get_silver_schema()

    # Driver holds only n_csv path rows — never row data.
    paths_df = spark.createDataFrame(
        [(str(p),) for p in paths], "source_path string"
    ).repartition(n_csv, "source_path")

    # Parse on executors: one whole CSV per task → streamed Arrow batches.
    # (This one-CSV-per-task parse is unchanged — the merge shuffle below runs
    # strictly after it.)
    silver_df = paths_df.mapInArrow(
        _make_parser(bronze_key, ingested_at, row_limit),
        schema=silver_schema,
    )

    # ── Merge small partitions into ~256 MB objects ──────────────────────────
    # mapInArrow keeps the ~220-CSV input partitioning and maxRecordsPerFile
    # only *splits* a partition (never merges), so a merge is needed to collapse
    # the many small/skewed per-CSV partitions into ~256 MB objects.
    #
    # Serverless constraint: AQE is ALREADY ENABLED by default on Databricks
    # Serverless and its configs are LOCKED — calling
    # ``spark.conf.set("spark.sql.adaptive.*", ...)`` raises
    # CONFIG_NOT_AVAILABLE (SQLSTATE 42K0I). So we must NOT set any adaptive
    # config here. The deterministic ``repartition(target_partitions)`` is the
    # sole, reliable merge mechanism: it forces a shuffle that redistributes all
    # rows across exactly ``target_partitions`` partitions, and the subsequent
    # per-partition maxRecordsPerFile cap keeps each output object near target.
    if approx_total_rows > 0 and target_partitions > 0:
        silver_df = silver_df.repartition(target_partitions)
    else:
        # Without a row estimate we cannot size the merge. Fall back to a
        # conservative merge by the known number of source CSVs so we never
        # emit the ~860 tiny files the per-CSV partitioning would otherwise
        # produce — but log loudly, because object sizing is not guaranteed.
        log.warning(
            "approx_total_rows not provided (got %d): cannot size the merge to "
            "~256 MB. Falling back to repartition(%d) by source CSV count; pass "
            "approx_total_rows (~total frame rows) for correct ~256 MB sizing.",
            approx_total_rows,
            n_csv,
        )
        silver_df = silver_df.repartition(n_csv)

    # Write to the _all/ staging CHILD only. No coalesce(1): Spark writes in
    # parallel and packs records across CSV boundaries into ~256 MB objects via
    # maxRecordsPerFile. validate_silver reads this staging path and writes the
    # split children (_passing/, _failed/, _diagnostics/).
    (
        silver_df.write.format("parquet")
        .option("compression", "snappy")
        .option("maxRecordsPerFile", max_records_per_file)
        .mode("overwrite")
        .save(staging_path)
    )

    # Counts come from a single post-write scan of the written Parquet. The
    # aggregation returns one small row of scalars (driver memory bounded);
    # inputFiles() is a metadata listing with no row scan.
    read_df = spark.read.parquet(staging_path)
    agg = read_df.agg(
        F.count(F.lit(1)).alias("rows"),
        F.countDistinct("source_file").alias("files"),
        F.countDistinct("source_file", "track_id").alias("vehicles"),
    ).first()
    frame_row_count = int(agg["rows"])
    distinct_source_files = int(agg["files"])
    logical_vehicle_count = int(agg["vehicles"])
    output_file_count = len(read_df.inputFiles())

    end_time = datetime.datetime.now(tz=datetime.timezone.utc)

    if frame_row_count == 0:
        log.error("silver write produced zero frame records: run_id=%s", run_id)
        return SilverWriteResult(
            source_csv=source_csv,
            bronze_key=bronze_key,
            silver_path=silver_s3_path,
            logical_vehicle_count=0,
            frame_row_count=0,
            rejected_record_count=0,
            ingested_at=ingested_at,
            start_time=start_time,
            end_time=end_time,
            status="failed",
            run_id=run_id,
            error="parser produced zero frame records",
            csv_count=n_csv,
            output_file_count=output_file_count,
            distinct_source_files=distinct_source_files,
            target_partitions=target_partitions if approx_total_rows > 0 else 0,
        )

    elapsed = (end_time - start_time).total_seconds()
    log.info(
        "silver write complete in %.1f s: %d CSV(s), %d rows, %d output file(s), "
        "%d distinct source_file → %s",
        elapsed,
        n_csv,
        frame_row_count,
        output_file_count,
        distinct_source_files,
        silver_s3_path,
    )

    return SilverWriteResult(
        source_csv=source_csv,
        bronze_key=bronze_key,
        silver_path=silver_s3_path,
        logical_vehicle_count=logical_vehicle_count,
        frame_row_count=frame_row_count,
        rejected_record_count=0,
        ingested_at=ingested_at,
        start_time=start_time,
        end_time=end_time,
        status="success",
        run_id=run_id,
        csv_count=n_csv,
        output_file_count=output_file_count,
        distinct_source_files=distinct_source_files,
        target_partitions=target_partitions if approx_total_rows > 0 else 0,
    )
