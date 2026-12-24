"""Unit tests for AwsConfig (src/traffic_data_elt/config/settings.py).

Covers:
- from_env() required/optional variable handling
- Bronze object-key construction and slash normalisation
- configuration validation errors
"""

from __future__ import annotations

import pytest

from traffic_data_elt.config import AwsConfig


class TestAwsConfigFromEnv:
    def test_requires_region(self, monkeypatch):
        monkeypatch.delenv("AWS_REGION", raising=False)
        monkeypatch.setenv("S3_BUCKET", "b")
        with pytest.raises(EnvironmentError, match="AWS_REGION"):
            AwsConfig.from_env(dotenv_path=None)

    def test_requires_bucket(self, monkeypatch):
        monkeypatch.setenv("AWS_REGION", "eu-central-1")
        monkeypatch.delenv("S3_BUCKET", raising=False)
        with pytest.raises(EnvironmentError, match="S3_BUCKET"):
            AwsConfig.from_env(dotenv_path=None)

    def test_defaults_applied(self, monkeypatch):
        monkeypatch.setenv("AWS_REGION", "eu-central-1")
        monkeypatch.setenv("S3_BUCKET", "my-bucket")
        for var in (
            "S3_BRONZE_LAYER_PREFIX",
            "S3_SILVER_LAYER_PREFIX",
            "S3_GOLD_LAYER_PREFIX",
            "S3_BRONZE_DATA_PREFIX",
            "S3_SILVER_DATA_PREFIX",
            "S3_GOLD_DATA_PREFIX",
            "ZENODO_URL",
            "S3_MULTIPART_CHUNK_BYTES",
            "S3_MULTIPART_THRESHOLD_BYTES",
            "HTTP_STREAM_CHUNK_BYTES",
        ):
            monkeypatch.delenv(var, raising=False)

        cfg = AwsConfig.from_env(dotenv_path=None)
        assert cfg.region == "eu-central-1"
        assert cfg.bucket == "my-bucket"
        assert cfg.bronze_layer_prefix == "bronze"
        assert cfg.silver_layer_prefix == "silver"
        assert cfg.gold_layer_prefix == "gold"
        assert cfg.bronze_data_prefix == "pneuma"
        assert cfg.silver_data_prefix == "pneuma/trajectories"
        assert cfg.gold_data_prefix == "pneuma/trajectory_summary"
        assert cfg.zenodo_url == ""
        assert cfg.multipart_chunk_bytes == 8 * 1024 * 1024
        assert cfg.multipart_threshold_bytes == 8 * 1024 * 1024
        assert cfg.http_chunk_bytes == 1 * 1024 * 1024

    def test_overrides_from_env(self, monkeypatch):
        monkeypatch.setenv("AWS_REGION", "us-east-2")
        monkeypatch.setenv("S3_BUCKET", "bkt")
        monkeypatch.setenv("S3_BRONZE_LAYER_PREFIX", "raw-bronze")
        monkeypatch.setenv("S3_BRONZE_DATA_PREFIX", "traffic")
        monkeypatch.setenv("ZENODO_URL", "https://example.org/x.zip?download=1")
        monkeypatch.setenv("S3_MULTIPART_CHUNK_BYTES", "16777216")
        monkeypatch.setenv("HTTP_STREAM_CHUNK_BYTES", "524288")

        cfg = AwsConfig.from_env(dotenv_path=None)
        assert cfg.bronze_layer_prefix == "raw-bronze"
        assert cfg.bronze_data_prefix == "traffic"
        assert cfg.zenodo_url == "https://example.org/x.zip?download=1"
        assert cfg.multipart_chunk_bytes == 16777216
        assert cfg.http_chunk_bytes == 524288


class TestBronzeKey:
    @pytest.fixture
    def cfg(self):
        # LAYER=bronze, DATA=pneuma → keys resolve under "bronze/pneuma".
        return AwsConfig(
            region="eu-central-1",
            bucket="b",
            bronze_layer_prefix="bronze",
            bronze_data_prefix="pneuma",
        )

    def test_simple_key(self, cfg):
        assert cfg.bronze_key("sample.zip") == "bronze/pneuma/sample.zip"

    def test_no_parts_returns_layer_and_data(self, cfg):
        assert cfg.bronze_key() == "bronze/pneuma"

    def test_normalises_slashes(self, cfg):
        assert cfg.bronze_key("2018/", "/archive.zip") == "bronze/pneuma/2018/archive.zip"

    def test_drops_empty_segments(self, cfg):
        assert cfg.bronze_key("", "sub", "", "x.zip") == "bronze/pneuma/sub/x.zip"

    def test_layer_data_do_not_double_slash(self):
        cfg = AwsConfig(
            region="r", bucket="b",
            bronze_layer_prefix="bronze/", bronze_data_prefix="/pneuma/",
        )
        assert cfg.bronze_key("f.zip") == "bronze/pneuma/f.zip"

    def test_empty_layer_and_data_raises(self):
        cfg = AwsConfig(
            region="r", bucket="b", bronze_layer_prefix="", bronze_data_prefix="",
        )
        with pytest.raises(ValueError):
            cfg.bronze_key("")


class TestCanonicalRoots:
    @pytest.fixture
    def cfg(self):
        return AwsConfig(region="us-east-2", bucket="traffic-data-v2-use2")

    def test_bronze_root(self, cfg):
        assert cfg.bronze_root() == "s3://traffic-data-v2-use2/bronze/pneuma"

    def test_silver_root(self, cfg):
        assert cfg.silver_root() == "s3://traffic-data-v2-use2/silver/pneuma/trajectories"

    def test_gold_root(self, cfg):
        assert cfg.gold_root() == "s3://traffic-data-v2-use2/gold/pneuma/trajectory_summary"

    def test_bronze_root_with_object(self, cfg):
        assert (
            cfg.bronze_root("pNEUMA_dataset.zip")
            == "s3://traffic-data-v2-use2/bronze/pneuma/pNEUMA_dataset.zip"
        )

    def test_no_test_segment_in_production_roots(self, cfg):
        for root in (cfg.bronze_root(), cfg.silver_root(), cfg.gold_root()):
            assert "/test/" not in root and not root.endswith("/test")


class TestTestProdPathIsolation:
    """The env='test' segment must produce SIBLING roots, never children of
    the production leaf — so a recursive production read cannot glob test data.
    """

    @pytest.fixture
    def cfg(self):
        return AwsConfig(region="us-east-2", bucket="traffic-data-v2-use2")

    def test_silver_test_is_sibling_not_child(self, cfg):
        prod = cfg.silver_root()
        test = cfg.silver_root(env="test")
        assert test == "s3://traffic-data-v2-use2/silver/test/pneuma/trajectories"
        # The test root must NOT live beneath the production root.
        assert not test.startswith(prod + "/")
        # And the production root must NOT live beneath the test root.
        assert not prod.startswith(test + "/")

    def test_gold_test_is_sibling_not_child(self, cfg):
        prod = cfg.gold_root()
        test = cfg.gold_root(env="test")
        assert test == (
            "s3://traffic-data-v2-use2/gold/test/pneuma/trajectory_summary"
        )
        assert not test.startswith(prod + "/")
        assert not prod.startswith(test + "/")

    def test_bronze_test_is_sibling(self, cfg):
        assert cfg.bronze_key("x.zip", env="test") == "bronze/test/pneuma/x.zip"

    def test_env_none_is_production_path(self, cfg):
        assert cfg.silver_key(env=None) == "silver/pneuma/trajectories"
        assert cfg.gold_key(env=None) == "gold/pneuma/trajectory_summary"

    def test_prod_recursive_read_cannot_reach_test_prefix(self, cfg):
        """A prefix-based (recursive) read of the prod key must not match test."""
        prod_prefix = cfg.silver_key() + "/"
        test_key = cfg.silver_key(env="test")
        assert not test_key.startswith(prod_prefix)


class TestSilverRunPrefixes:
    """Run-versioned Silver prefixes and the _CURRENT control object.

    Each run writes under ``silver/[env/]pneuma/trajectories/runs/<run_id>/``;
    ``_CURRENT`` is a sibling of ``runs/``, not inside it. Test/prod runs are
    siblings, never overlapping, so a recursive read of one can never glob the
    other (or the control object).
    """

    @pytest.fixture
    def cfg(self):
        return AwsConfig(region="us-east-2", bucket="traffic-data-v2-use2")

    def test_silver_run_root_is_under_data_leaf(self, cfg):
        assert cfg.silver_run_root("r1") == (
            "s3://traffic-data-v2-use2/silver/pneuma/trajectories/runs/r1"
        )

    def test_current_key_is_sibling_of_runs_not_inside(self, cfg):
        current = cfg.silver_current_key()
        runs = cfg.silver_key("runs")
        assert current == "silver/pneuma/trajectories/_CURRENT"
        assert not current.startswith(runs + "/")

    def test_current_uri(self, cfg):
        assert cfg.silver_current_uri() == (
            "s3://traffic-data-v2-use2/silver/pneuma/trajectories/_CURRENT"
        )

    def test_run_prefix_cannot_overlap_parent_root(self, cfg):
        root = cfg.silver_root()
        run = cfg.silver_run_root("r1")
        assert run.startswith(root + "/runs/")
        # The run prefix is strictly below the data root, never equal to it.
        assert run != root

    def test_test_and_prod_runs_are_siblings(self, cfg):
        prod_run = cfg.silver_run_root("r1")
        test_run = cfg.silver_run_root("r1", env="test")
        assert prod_run == "s3://traffic-data-v2-use2/silver/pneuma/trajectories/runs/r1"
        assert test_run == (
            "s3://traffic-data-v2-use2/silver/test/pneuma/trajectories/runs/r1"
        )
        # Neither run path is a prefix of the other (different env branches).
        assert not prod_run.startswith(test_run + "/")
        assert not test_run.startswith(prod_run + "/")

    def test_runs_listing_does_not_include_current(self, cfg):
        runs_prefix = cfg.silver_key("runs") + "/"
        current = cfg.silver_current_key()
        # _CURRENT lives beside runs/, not under it → an S3 list of runs/ can't
        # reach the control object (it is not a CommonPrefix under runs/).
        assert not current.startswith(runs_prefix)

    def test_distinct_run_ids_are_distinct_prefixes(self, cfg):
        assert cfg.silver_run_root("rA") != cfg.silver_run_root("rB")

    def test_run_key_requires_run_id(self, cfg):
        with pytest.raises(ValueError):
            cfg.silver_run_key("")
