"""Unit tests for the run-versioned Silver promotion + retention model.

Covers the orchestration pieces in ``production_pipeline.py`` that the
Airflow DAG calls after the Silver notebook succeeds:

  * ``write_silver_current`` / ``read_silver_current`` — the tiny ``_CURRENT``
    control object that names the promoted run (promotion = one small S3 PUT,
    NOT a copy/rewrite of the Silver data).
  * ``cleanup_old_silver_runs`` — keep only the promoted run, remove every
    other run prefix (previous success + failed/incomplete).
  * ``silver_job_params`` / ``gold_job_params`` — the Airflow→Databricks
    contract that hands Silver a run-versioned output path and hands Gold the
    validated run prefix (never the parent ``.../trajectories/`` directory).

A fake boto3 S3 client (no network) exercises the helpers deterministically.
"""

from __future__ import annotations

from io import BytesIO

import pytest
from botocore.exceptions import ClientError

from traffic_data_elt.config import AwsConfig
from traffic_data_elt.databricks import production_pipeline as pp

# ---------------------------------------------------------------------------
# Fake S3 client (no network)
# ---------------------------------------------------------------------------


class _FakeS3:
    """Minimal boto3 S3 client for the promotion/retention helpers.

    Stores objects in a dict. Supports the subset of the boto3 API the helpers
    use: ``put_object``, ``get_object``, ``delete_objects`` and a
    ``list_objects_v2`` paginator (with and without ``Delimiter``).
    """

    def __init__(self, objects: dict[str, bytes] | None = None):
        self.objects: dict[str, bytes] = dict(objects or {})
        self.put_calls: list[tuple[str, str, bytes]] = []
        self.delete_calls: list[tuple[str, list[dict[str, str]]]] = []

    def put_object(self, *, Bucket, Key, Body, **_):
        self.objects[Key] = Body if isinstance(Body, bytes) else bytes(Body)
        self.put_calls.append((Bucket, Key, self.objects[Key]))

    def get_object(self, *, Bucket, Key, **_):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}},
                               "GetObject")
        return {"Body": BytesIO(self.objects[Key])}

    def delete_objects(self, *, Bucket, Delete):
        keys = [o["Key"] for o in Delete["Objects"]]
        self.delete_calls.append((Bucket, keys))
        for k in keys:
            self.objects.pop(k, None)

    def get_paginator(self, name):
        if name != "list_objects_v2":
            raise ValueError(name)

        s3 = self

        def paginate(*, Bucket, Prefix, Delimiter=None):
            matching = sorted(k for k in s3.objects if k.startswith(Prefix))
            if Delimiter == "/":
                subs: set[str] = set()
                for k in matching:
                    rest = k[len(Prefix):]
                    if "/" in rest:
                        subs.add(rest.split("/", 1)[0] + "/")
                yield {"CommonPrefixes": [{"Prefix": Prefix + s} for s in sorted(subs)]}
            else:
                # Chunk into <=1000-key pages (S3 limit).
                for i in range(0, len(matching), 1000):
                    yield {"Contents": [{"Key": k} for k in matching[i:i + 1000]]}

        return _FakePaginator(paginate)


class _FakePaginator:
    """Holds a closure-based ``paginate`` callable (avoids class-body scoping)."""

    def __init__(self, paginate_fn):
        self.paginate = paginate_fn


def _aws():
    return AwsConfig(region="us-east-2", bucket="traffic-data-v2-use2")


# ---------------------------------------------------------------------------
# write_silver_current / read_silver_current
# ---------------------------------------------------------------------------


class TestSilverCurrentRoundTrip:
    def test_write_then_read_returns_run_id(self):
        s3 = _FakeS3()
        aws = _aws()
        pp.write_silver_current(aws, "rAAA", s3_client=s3)
        # Exactly one small object written, at the _CURRENT key (not a Silver copy).
        assert len(s3.put_calls) == 1
        _bucket, key, _body = s3.put_calls[0]
        assert key == aws.silver_current_key()
        assert "runs/" not in key  # _CURRENT is a sibling of runs/, not inside it
        # The promoted run_id is recoverable.
        assert pp.read_silver_current(aws, s3_client=s3) == "rAAA"

    def test_read_returns_none_when_no_current(self):
        s3 = _FakeS3()
        assert pp.read_silver_current(_aws(), s3_client=s3) is None

    def test_promotion_overwrites_previous_current(self):
        s3 = _FakeS3()
        aws = _aws()
        pp.write_silver_current(aws, "rOLD", s3_client=s3)
        pp.write_silver_current(aws, "rNEW", s3_client=s3)
        assert pp.read_silver_current(aws, s3_client=s3) == "rNEW"

    def test_write_requires_run_id(self):
        with pytest.raises(ValueError):
            pp.write_silver_current(_aws(), "", s3_client=_FakeS3())


# ---------------------------------------------------------------------------
# cleanup_old_silver_runs — keep promoted run, remove the rest
# ---------------------------------------------------------------------------


def _seed_run(s3, aws, run_id, n_files=2):
    for i in range(n_files):
        s3.objects[f"{aws.silver_run_key(run_id)}/part-{i}.parquet"] = b"parquet"


class TestCleanupOldSilverRuns:
    def test_keeps_promoted_removes_others(self):
        s3 = _FakeS3()
        aws = _aws()
        for rid in ("rKEEP", "rFAIL1", "rFAIL2", "rOLD"):
            _seed_run(s3, aws, rid)
        removed = pp.cleanup_old_silver_runs(aws, "rKEEP", s3_client=s3)
        assert sorted(removed) == ["rFAIL1", "rFAIL2", "rOLD"]
        # Promoted run data survives.
        assert all(
            k.startswith(aws.silver_run_key("rKEEP"))
            for k in s3.objects
            if "/runs/" in k
        )
        # Other run prefixes are gone.
        for rid in ("rFAIL1", "rFAIL2", "rOLD"):
            assert not any(k.startswith(aws.silver_run_key(rid)) for k in s3.objects)

    def test_only_one_run_is_a_noop(self):
        s3 = _FakeS3()
        aws = _aws()
        _seed_run(s3, aws, "rONLY")
        removed = pp.cleanup_old_silver_runs(aws, "rONLY", s3_client=s3)
        assert removed == []
        # Nothing deleted.
        assert not s3.delete_calls

    def test_does_not_touch_current_object(self):
        s3 = _FakeS3()
        aws = _aws()
        _seed_run(s3, aws, "rKEEP")
        _seed_run(s3, aws, "rDEL")
        s3.objects[aws.silver_current_key()] = b"rKEEP\n..."
        pp.cleanup_old_silver_runs(aws, "rKEEP", s3_client=s3)
        assert aws.silver_current_key() in s3.objects

    def test_requires_keep_run_id(self):
        with pytest.raises(ValueError):
            pp.cleanup_old_silver_runs(_aws(), "", s3_client=_FakeS3())


# ---------------------------------------------------------------------------
# Failure-midway does not promote (promotion is explicit, not automatic)
# ---------------------------------------------------------------------------


class TestFailureDoesNotPromote:
    def test_skipping_write_silver_current_leaves_old_current_intact(self):
        """If the Silver notebook fails midway, the DAG never reaches the
        promotion step. Modeling that: the old _CURRENT is written, then the
        new run is NOT promoted (write_silver_current not called) → the read
        still returns the old run, proving the previous snapshot is untouched."""
        s3 = _FakeS3()
        aws = _aws()
        pp.write_silver_current(aws, "rOLD", s3_client=s3)
        # ... new Silver run fails midway; promotion step is never reached ...
        assert pp.read_silver_current(aws, s3_client=s3) == "rOLD"


# ---------------------------------------------------------------------------
# Gold receives the validated run-specific Silver path (not the parent dir)
# ---------------------------------------------------------------------------


class TestGoldRunPathContract:
    def test_silver_job_params_carry_run_versioned_path_and_run_id(self):
        aws = _aws()
        run_id = "rABC"
        run_path = aws.silver_run_root(run_id)
        params = pp.silver_job_params(
            "w.whl", aws.bucket, "bronze/pneuma/x.zip", run_path,
            uc_catalog="workspace", uc_schema="default", uc_volume="v2_temp",
            silver_run_id=run_id,
        )
        assert params["SILVER_OUTPUT_PATH"] == run_path
        assert params["SILVER_RUN_ID"] == run_id
        assert "/runs/" in run_path and run_path.endswith(f"/runs/{run_id}")
        # No secrets leak into job params.
        for forbidden in ("NEON_DB_PASSWORD", "AWS_SECRET_ACCESS_KEY", "DATABRICKS_TOKEN"):
            assert forbidden not in params

    def test_gold_receives_run_prefix_not_parent(self):
        aws = _aws()
        run_id = "rABC"
        run_path = aws.silver_run_root(run_id)
        gold_root = aws.gold_root()
        params = pp.gold_job_params("w.whl", run_path, gold_root)
        silver_input = params["SILVER_INPUT_PATH"]
        # Gold reads EXACTLY the run prefix …
        assert silver_input == run_path
        # … and NOT the canonical parent (which could glob partial/old runs).
        assert silver_input != aws.silver_root()
        assert not aws.silver_root().startswith(silver_input)
        assert silver_input.startswith(aws.silver_root() + "/runs/")

    def test_promotion_is_a_single_small_put_not_a_silver_rewrite(self):
        """No unnecessary full Silver rewrite: promotion writes one tiny object
        and never reads/copies Silver Parquet data."""
        s3 = _FakeS3()
        aws = _aws()
        _seed_run(s3, aws, "rNEW", n_files=3)
        pp.write_silver_current(aws, "rNEW", s3_client=s3)
        assert len(s3.put_calls) == 1
        # No Silver data was deleted or copied during promotion.
        assert not s3.delete_calls


# ---------------------------------------------------------------------------
# resolve_keep_run_id — robust to a missing upstream XCom (standalone test)
# ---------------------------------------------------------------------------


class TestResolveKeepRunId:
    def test_cfg_silver_run_id_wins(self):
        s3 = _FakeS3()
        aws = _aws()
        pp.write_silver_current(aws, "rCURRENT", s3_client=s3)
        # cfg carries the run this DAG just promoted — that wins even if
        # _CURRENT points at a different (older) run.
        assert pp.resolve_keep_run_id({"silver_run_id": "rNEW"}, aws, s3_client=s3) == "rNEW"

    def test_cfg_none_falls_back_to_current(self):
        s3 = _FakeS3()
        aws = _aws()
        pp.write_silver_current(aws, "rCURRENT", s3_client=s3)
        # Standalone UI test: no upstream XCom (cfg=None) → read _CURRENT.
        assert pp.resolve_keep_run_id(None, aws, s3_client=s3) == "rCURRENT"

    def test_cfg_without_run_id_falls_back_to_current(self):
        s3 = _FakeS3()
        aws = _aws()
        pp.write_silver_current(aws, "rCURRENT", s3_client=s3)
        assert pp.resolve_keep_run_id({"silver_rows": 1234}, aws, s3_client=s3) == "rCURRENT"

    def test_returns_none_when_neither_available(self):
        # No cfg run id AND no _CURRENT → None (caller skips cleanup, no crash).
        s3 = _FakeS3()
        aws = _aws()
        assert pp.resolve_keep_run_id(None, aws, s3_client=s3) is None

    def test_returns_none_for_empty_current_body(self):
        s3 = _FakeS3()
        aws = _aws()
        s3.objects[aws.silver_current_key()] = b"   \n"
        assert pp.resolve_keep_run_id(None, aws, s3_client=s3) is None
