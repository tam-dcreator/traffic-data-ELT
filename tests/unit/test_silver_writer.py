"""Unit tests for src/traffic_data_elt/databricks/silver_writer.py.

Tests the executor-parallel parse surface that does NOT require PySpark:

- ``parse_file_to_rows``: the per-task/per-file seam — row shape, field order,
  km/h → m/s conversion, provenance, per-file ``source_file`` survival,
  whole-file-never-split-mid-record, and that it streams (is a generator) so
  driver/executor memory never grows with the file's total row count.
- File-sizing constant / guards: ``MAX_RECORDS_PER_FILE`` derivation, the
  run-prefix guard, and the ``max_records_per_file`` / empty-paths guards on
  ``write_silver`` (reached before any Spark call).
- A narrow Arrow-assembly check (skipped without ``pyarrow``) that the wrapper
  builds a ``RecordBatch`` with the schema's field names and the correct
  ``ingested_at`` timestamp type.

``write_silver`` end-to-end needs a live SparkSession and is covered by the
opt-in integration test only; its input-validation guards run before Spark is
touched and are exercised here.
"""

from __future__ import annotations

import datetime
import types
from pathlib import Path

import pytest

from traffic_data_elt.databricks.silver_writer import (
    MAX_RECORDS_PER_FILE,
    parse_file_to_rows,
    records_per_object,
    target_partition_count,
    write_silver,
)
from traffic_data_elt.extract.pneuma import PneumaRecord  # noqa: F401 (schema parity doc)

# ---------------------------------------------------------------------------
# Shared fixtures
# ---------------------------------------------------------------------------

_INGESTED_AT = datetime.datetime(2025, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc)
_BRONZE_KEY = "bronze/pneuma/test/pnemas-sample.zip"

_HEADER = (
    "track_id; type; traveled_d; avg_speed; lat; lon; speed; lon_acc; lat_acc; time\n"
)
# Two frames for one track. Speeds are in km/h (source units); Silver divides
# by 3.6. Frame speed 18.0 km/h → 5.0 m/s; avg_speed 36.0 km/h → 10.0 m/s.
_F1 = "37.977391; 23.737688; 18.0; 0.0518; -0.0299; 0.000000"
_F2 = "37.977391; 23.737688; 18.0; 0.0000;  0.0000; 0.040000"


def _two_frame_row(track_id: int = 1, *, avg_speed: float = 36.0) -> str:
    return f"{track_id}; Car; 48.85; {avg_speed}; {_F1}; {_F2};\n"


def _csv_lines(body: str) -> list[str]:
    """Header + body split into physical lines (one logical record per row)."""
    return (_HEADER + body).splitlines(keepends=True)


def _rows_for(body: str, source_file: str = "pnemas.csv", **kw) -> list[tuple]:
    return list(
        parse_file_to_rows(
            _csv_lines(body),
            source_file,
            bronze_key=_BRONZE_KEY,
            ingested_at=_INGESTED_AT,
            **kw,
        )
    )


def _idx():
    from traffic_data_elt.databricks.schemas.silver_schema import SILVER_FIELD_NAMES

    return {name: i for i, name in enumerate(SILVER_FIELD_NAMES)}


# ---------------------------------------------------------------------------
# parse_file_to_rows — row shape / field order / conversion / provenance
# ---------------------------------------------------------------------------

class TestParseFileToRows:
    def test_row_shape_is_13_fields(self):
        rows = _rows_for(_two_frame_row(1))
        assert len(rows) == 2
        assert all(len(r) == 13 for r in rows)

    def test_field_order_matches_silver_schema(self):
        from traffic_data_elt.databricks.schemas.silver_schema import SILVER_FIELD_NAMES

        rows = _rows_for(_two_frame_row(7))
        idx = {name: i for i, name in enumerate(SILVER_FIELD_NAMES)}
        row = rows[0]
        assert row[idx["source_file"]] == "pnemas.csv"
        assert row[idx["track_id"]] == 7
        assert row[idx["vehicle_type"]] == "Car"
        assert row[idx["traveled_d_m"]] == pytest.approx(48.85)
        assert row[idx["lat"]] == pytest.approx(37.977391)
        assert row[idx["lon"]] == pytest.approx(23.737688)
        assert row[idx["timestamp_s"]] == pytest.approx(0.0)
        assert row[idx["bronze_key"]] == _BRONZE_KEY
        assert row[idx["ingested_at"]] == _INGESTED_AT

    def test_speed_converted_kmh_to_ms(self):
        """Frame 18 km/h → 5 m/s; avg 36 km/h → 10 m/s at the Silver boundary."""
        idx = _idx()
        rows = _rows_for(_two_frame_row(1, avg_speed=36.0))
        row = rows[0]
        assert row[idx["speed_ms"]] == pytest.approx(18.0 / 3.6)
        assert row[idx["speed_ms"]] == pytest.approx(5.0)
        assert row[idx["avg_speed_ms"]] == pytest.approx(36.0 / 3.6)
        assert row[idx["avg_speed_ms"]] == pytest.approx(10.0)

    def test_accelerations_passed_through_unchanged(self):
        idx = _idx()
        row = _rows_for(_two_frame_row(1))[0]
        # lon_acc/lat_acc from _F1 are already m/s² — never divided by 3.6.
        assert row[idx["lon_acc_ms2"]] == pytest.approx(0.0518)
        assert row[idx["lat_acc_ms2"]] == pytest.approx(-0.0299)

    def test_provenance_on_all_rows(self):
        rows = _rows_for(_two_frame_row(1) + _two_frame_row(2))
        assert len(rows) == 4
        for row in rows:
            assert row[-2] == _BRONZE_KEY   # bronze_key is second-to-last
            assert row[-1] == _INGESTED_AT  # ingested_at is last

    def test_row_limit_respected(self):
        rows = _rows_for(
            _two_frame_row(1) + _two_frame_row(2) + _two_frame_row(3), row_limit=1
        )
        idx = _idx()
        assert {r[idx["track_id"]] for r in rows} == {1}


# ---------------------------------------------------------------------------
# Per-file source_file survival (multi-file)
# ---------------------------------------------------------------------------

class TestSourceFilePreserved:
    def test_each_file_stamps_its_own_name(self):
        """Parsing each file independently stamps that file's name on its rows."""
        rows_a = _rows_for(_two_frame_row(1), source_file="d1.csv")
        rows_b = _rows_for(_two_frame_row(1) + _two_frame_row(2), source_file="d2.csv")

        idx = _idx()
        assert {r[idx["source_file"]] for r in rows_a} == {"d1.csv"}
        assert {r[idx["source_file"]] for r in rows_b} == {"d2.csv"}
        # Union across files preserves every source (as the executor union does).
        all_sources = {r[idx["source_file"]] for r in (*rows_a, *rows_b)}
        assert all_sources == {"d1.csv", "d2.csv"}
        assert len(rows_a) == 2 and len(rows_b) == 4


# ---------------------------------------------------------------------------
# Whole-file integrity: a record split across physical lines → one logical record
# ---------------------------------------------------------------------------

class TestWholeFileNeverSplitMidRecord:
    def test_record_spanning_multiple_physical_lines_is_one_vehicle(self):
        """A single logical record wrapped across physical lines (the pNEUMA
        ~32 KB wrap, Case 1: line ends with ';') yields one vehicle's frames,
        not fragments."""
        # Split the two-frame row at a ';' boundary across two physical lines.
        logical = _two_frame_row(1).rstrip("\n")
        split_at = logical.index(";", logical.index("Car")) + 1  # after 'Car;'
        line_a = logical[:split_at] + "\n"      # ends with ';' → Case 1 join
        line_b = logical[split_at:] + "\n"
        lines = [_HEADER, line_a, line_b]

        rows = list(
            parse_file_to_rows(
                lines, "wrapped.csv",
                bronze_key=_BRONZE_KEY, ingested_at=_INGESTED_AT,
            )
        )
        idx = _idx()
        # One logical vehicle (track_id 1), its two frames reassembled — not
        # two half-records.
        assert {r[idx["track_id"]] for r in rows} == {1}
        assert len(rows) == 2


# ---------------------------------------------------------------------------
# Streaming / bounded memory evidence (AC8)
# ---------------------------------------------------------------------------

class TestStreaming:
    def test_returns_a_generator_not_a_list(self):
        gen = parse_file_to_rows(
            _csv_lines(_two_frame_row(1)), "pnemas.csv",
            bronze_key=_BRONZE_KEY, ingested_at=_INGESTED_AT,
        )
        assert isinstance(gen, types.GeneratorType)

    def test_yields_incrementally_from_a_lazy_line_source(self):
        """A large lazy line generator is consumed incrementally: the first row
        is produced long before the (unbounded) source is exhausted, proving no
        total-sized list is materialised."""
        n_tracks = 100_000

        def line_gen():
            yield _HEADER
            for t in range(1, n_tracks + 1):
                yield _two_frame_row(t)

        gen = parse_file_to_rows(
            line_gen(), "pnemas.csv",
            bronze_key=_BRONZE_KEY, ingested_at=_INGESTED_AT,
        )
        # Pulling just the first frame must not require draining the source.
        first = next(gen)
        idx = _idx()
        assert first[idx["track_id"]] == 1


# ---------------------------------------------------------------------------
# File-sizing constant and write_silver pre-Spark guards
# ---------------------------------------------------------------------------

class TestFileSizingAndGuards:
    def test_max_records_per_file_exact_derivation(self):
        # 256 MiB ÷ 11 measured bytes/row, exact floor division.
        assert MAX_RECORDS_PER_FILE == (256 * 1024 * 1024) // 11
        assert MAX_RECORDS_PER_FILE == 24_403_223

    def test_records_per_object_measured_and_legacy(self):
        # Measured 11 bytes/row → the module constant; legacy 128 → old value.
        assert records_per_object(11) == 24_403_223
        assert records_per_object(11) == MAX_RECORDS_PER_FILE
        assert records_per_object(128) == 2_097_152

    def test_records_per_object_non_positive_raises(self):
        with pytest.raises(ValueError, match="approx_compressed_bytes_per_row"):
            records_per_object(0)
        with pytest.raises(ValueError, match="approx_compressed_bytes_per_row"):
            records_per_object(-5)
        with pytest.raises(ValueError, match="target_object_mib"):
            records_per_object(11, target_object_mib=0)

    def test_target_partition_count_real_run(self):
        # 1,657,948,131 rows / 24,403,223 rows-per-object → 68 objects.
        assert target_partition_count(1_657_948_131, 24_403_223) == 68

    def test_target_partition_count_edge_cases(self):
        # Exact multiple → no rounding up.
        assert target_partition_count(24_403_223 * 3, 24_403_223) == 3
        # One row over an exact multiple → rounds up.
        assert target_partition_count(24_403_223 * 3 + 1, 24_403_223) == 4
        # No estimate → single partition.
        assert target_partition_count(0, 24_403_223) == 1
        # Negative estimate → clamped to 1.
        assert target_partition_count(-100, 24_403_223) == 1
        # Fewer rows than one object → still at least 1.
        assert target_partition_count(5, 24_403_223) == 1

    def test_empty_csv_paths_raises_before_spark(self):
        with pytest.raises(ValueError, match="at least one CSV path"):
            write_silver(
                spark=None,  # guard runs before Spark is touched
                csv_paths=[],
                bronze_key=_BRONZE_KEY,
                silver_s3_path="s3://b/silver/pneuma/trajectories/runs/r1/",
            )

    def test_non_run_prefix_path_raises(self):
        """The writer targets the run prefix and refuses the canonical parent."""
        with pytest.raises(ValueError, match="/runs/"):
            write_silver(
                spark=None,
                csv_paths=[Path("a.csv")],
                bronze_key=_BRONZE_KEY,
                silver_s3_path="s3://b/silver/pneuma/trajectories/",
            )

    def test_run_prefix_path_passes_guard(self):
        """A valid run prefix passes the input guards (the call proceeds past
        them and only then fails reaching Spark — ModuleNotFoundError without
        pyspark installed, or AttributeError on the None session when it is).
        This proves the guard itself accepted the run prefix."""
        with pytest.raises((ModuleNotFoundError, AttributeError, TypeError)):
            write_silver(
                spark=None,
                csv_paths=[Path("a.csv")],
                bronze_key=_BRONZE_KEY,
                silver_s3_path="s3://b/silver/pneuma/trajectories/runs/r1/",
            )

    def test_non_positive_max_records_per_file_raises(self):
        with pytest.raises(ValueError, match="max_records_per_file must be positive"):
            write_silver(
                spark=None,
                csv_paths=[Path("a.csv")],
                bronze_key=_BRONZE_KEY,
                silver_s3_path="s3://b/silver/pneuma/trajectories/runs/r1/",
                max_records_per_file=0,
            )

    def test_new_sizing_params_default_safely_and_reach_spark(self):
        """The new sizing params default safely and ``max_records_per_file=None``
        is accepted: the guards derive it from the bytes/row knob, pass, and the
        call only then fails reaching Spark (ModuleNotFoundError without pyspark,
        or AttributeError/TypeError on the None session). This proves None is
        accepted and derivation happened before Spark."""
        with pytest.raises((ModuleNotFoundError, AttributeError, TypeError)):
            write_silver(
                spark=None,
                csv_paths=[Path("a.csv")],
                bronze_key=_BRONZE_KEY,
                silver_s3_path="s3://b/silver/pneuma/trajectories/runs/r1/",
                max_records_per_file=None,
                approx_total_rows=1_000_000,
            )

    def test_zero_bytes_per_row_raises_before_spark(self):
        """A non-positive ``approx_compressed_bytes_per_row`` fails the derived
        rows-per-object guard before any Spark call."""
        with pytest.raises(ValueError, match="approx_compressed_bytes_per_row"):
            write_silver(
                spark=None,
                csv_paths=[Path("a.csv")],
                bronze_key=_BRONZE_KEY,
                silver_s3_path="s3://b/silver/pneuma/trajectories/runs/r1/",
                approx_compressed_bytes_per_row=0,
            )


# ---------------------------------------------------------------------------
# Arrow assembly (skipped without pyarrow) — schema field names + timestamp type
# ---------------------------------------------------------------------------

class TestArrowAssembly:
    def test_record_batch_schema_and_ingested_at_type(self):
        pa = pytest.importorskip("pyarrow")

        from traffic_data_elt.databricks.schemas.silver_schema import SILVER_FIELD_NAMES
        from traffic_data_elt.databricks.silver_writer import (
            _rows_to_record_batch,
            _silver_arrow_schema,
        )

        arrow_schema = _silver_arrow_schema()
        rows = _rows_for(_two_frame_row(1))
        batch = _rows_to_record_batch(rows, arrow_schema)

        assert batch.schema.names == SILVER_FIELD_NAMES
        ingested_type = batch.schema.field("ingested_at").type
        assert pa.types.is_timestamp(ingested_type)
        assert ingested_type.unit == "us"
        assert ingested_type.tz == "UTC"


# ---------------------------------------------------------------------------
# AwsConfig.silver_key() — unrelated regression, retained
# ---------------------------------------------------------------------------

class TestSilverKey:
    """Regression tests for AwsConfig.silver_key()."""

    @pytest.fixture
    def cfg(self):
        from traffic_data_elt.config import AwsConfig
        return AwsConfig(
            region="eu-central-1", bucket="b",
            silver_layer_prefix="silver", silver_data_prefix="pneuma/trajectories",
        )

    def test_simple_silver_key(self, cfg):
        assert cfg.silver_key("part.parquet") == (
            "silver/pneuma/trajectories/part.parquet"
        )

    def test_no_parts_returns_layer_and_data(self, cfg):
        assert cfg.silver_key() == "silver/pneuma/trajectories"

    def test_normalises_slashes(self, cfg):
        assert cfg.silver_key("sub/", "/x/") == "silver/pneuma/trajectories/sub/x"

    def test_empty_raises(self):
        from traffic_data_elt.config import AwsConfig
        cfg = AwsConfig(
            region="r", bucket="b", silver_layer_prefix="", silver_data_prefix="",
        )
        with pytest.raises(ValueError):
            cfg.silver_key("")
