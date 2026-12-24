"""Reusable orchestration logic for the V2 production pipeline.

This module holds the pure, unit-testable building blocks the production
Airflow DAG orchestrates, so the DAG file itself stays thin and the logic can
be tested without Airflow installed:

    * Bronze object-name derivation from the source URL (path only)
    * canonical S3 path resolution (delegates to :class:`AwsConfig`)
    * Databricks serverless job submission via the CLI (injectable runner)
    * Airflow → Databricks job-parameter contracts (never carrying a password)
    * Neon production data-plane validation against Gold metrics

No secrets are read or logged here.  The Neon password is provided to
Databricks exclusively via a Databricks secret scope (the notebook reads it);
the loader parameters built here reference the scope/key by name only.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from urllib.parse import urlparse

from traffic_data_elt.config import AwsConfig
from traffic_data_elt.databricks.bootstrap import (
    CommandRunner,
    _databricks_argv,
    default_command_runner,
)
from traffic_data_elt.utils import get_logger

log = get_logger(__name__)


# ---------------------------------------------------------------------------
# Bronze object naming (URL path only, query ignored)
# ---------------------------------------------------------------------------


def derive_bronze_object_name(source_url: str) -> str:
    """Return the archive filename from *source_url* using the PATH only.

    Query parameters (e.g. ``?download=1``) are ignored, and the real archive
    filename from the URL path is preserved.

    Example
    -------
    ``derive_bronze_object_name("https://x.com/records/1/file/dataset.zip?download=1")``
    returns ``"dataset.zip"``.

    Raises
    ------
    ValueError
        If no filename can be derived from the URL path.
    """
    if not source_url:
        raise ValueError("source_url is required to derive the Bronze object name")
    path = urlparse(source_url).path
    name = path.rstrip("/").split("/")[-1] if path else ""
    if not name:
        raise ValueError(
            f"cannot derive a Bronze object name from URL path {path!r}"
        )
    return name


# ---------------------------------------------------------------------------
# Resolved production paths
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ResolvedPaths:
    """Fully-resolved, non-secret S3 paths for a production run."""

    bucket: str
    region: str
    bronze_object_name: str
    bronze_key: str            # e.g. bronze/pneuma/pNEUMA_dataset.zip
    bronze_uri: str            # s3://<bucket>/<bronze_key>
    silver_root: str           # s3://<bucket>/silver/pneuma/trajectories
    gold_root: str             # s3://<bucket>/gold/pneuma/trajectory_summary

    def as_dict(self) -> dict[str, str]:
        return {
            "bucket": self.bucket,
            "region": self.region,
            "bronze_object_name": self.bronze_object_name,
            "bronze_key": self.bronze_key,
            "bronze_uri": self.bronze_uri,
            "silver_root": self.silver_root,
            "gold_root": self.gold_root,
        }


def resolve_paths(aws: AwsConfig, *, source_url: str | None = None) -> ResolvedPaths:
    """Resolve the production Bronze/Silver/Gold paths from *aws* config.

    The Bronze object name comes from *source_url* (or ``aws.zenodo_url``); the
    Bronze object lives at ``<bronze-layer>/<bronze-data>/<object-name>``.
    Silver/Gold roots are the canonical dataset roots (no ``/test/``).
    """
    url = source_url or aws.zenodo_url
    object_name = derive_bronze_object_name(url)
    bronze_key = aws.bronze_key(object_name)
    return ResolvedPaths(
        bucket=aws.bucket,
        region=aws.region,
        bronze_object_name=object_name,
        bronze_key=bronze_key,
        bronze_uri=aws.s3_uri(bronze_key),
        silver_root=aws.silver_root(),
        gold_root=aws.gold_root(),
    )


# ---------------------------------------------------------------------------
# Bronze idempotency (head-before-upload)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class BronzeObjectState:
    """Existence/size metadata for a Bronze object (no signed URLs / creds)."""

    exists: bool
    size_bytes: int | None = None
    reuse: bool = False
    reason: str = ""


def inspect_bronze_object(
    bucket: str, key: str, *, s3_client=None, region: str | None = None,
    expected_length: int | None = None,
) -> BronzeObjectState:
    """HEAD the Bronze object and decide whether it can be reused.

    Reuse when the object exists with non-zero size and — when *expected_length*
    is known (Content-Length from the source) — the sizes match.  Never logs
    signed URLs or credentials.

    A retry of the ingest task must not re-transfer ~15 GB when a valid object
    already exists.
    """
    import boto3
    from botocore.exceptions import ClientError

    client = s3_client or boto3.client("s3", region_name=region)
    try:
        head = client.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            return BronzeObjectState(exists=False, reason="absent")
        raise
    size = int(head.get("ContentLength", 0))
    if size <= 0:
        return BronzeObjectState(exists=True, size_bytes=size, reuse=False,
                                 reason="zero-size object; will re-upload")
    if expected_length is not None and expected_length > 0 and size != expected_length:
        return BronzeObjectState(
            exists=True, size_bytes=size, reuse=False,
            reason=f"size {size} != expected {expected_length}; will re-upload",
        )
    return BronzeObjectState(exists=True, size_bytes=size, reuse=True,
                             reason="valid existing object; reused")


# ---------------------------------------------------------------------------
# Databricks serverless job submission (CLI, injectable runner)
# ---------------------------------------------------------------------------


def build_notebook_job_json(
    run_name: str,
    notebook_path: str,
    base_parameters: dict[str, str],
) -> dict:
    """Build a serverless single-notebook ``databricks jobs submit`` payload."""
    return {
        "run_name": run_name,
        "tasks": [
            {
                "task_key": run_name.replace(" ", "_")[:100],
                "notebook_task": {
                    "notebook_path": notebook_path,
                    "base_parameters": base_parameters,
                },
                "environment_key": "default",
            }
        ],
        "environments": [
            {"environment_key": "default", "spec": {"client": "3"}}
        ],
    }


class DatabricksJobError(RuntimeError):
    """Raised when a Databricks job submission or run fails."""


def submit_notebook_job(
    profile: str,
    run_name: str,
    notebook_path: str,
    base_parameters: dict[str, str],
    *,
    runner: CommandRunner = default_command_runner,
) -> str:
    """Submit a serverless notebook job and return its ``run_id`` (as str).

    Uses ``databricks jobs submit --json <payload> --no-wait``.  Raises
    :class:`DatabricksJobError` on submission failure.
    """
    payload = build_notebook_job_json(run_name, notebook_path, base_parameters)
    res = runner(
        _databricks_argv(profile, "jobs", "submit", "--json", json.dumps(payload),
                         "--no-wait")
    )
    if not res.ok:
        raise DatabricksJobError(f"job submit failed: {res.stderr.strip()}")
    try:
        run_id = json.loads(res.stdout)["run_id"]
    except (json.JSONDecodeError, KeyError) as exc:
        raise DatabricksJobError(
            f"could not parse run_id from submit output: {exc}"
        ) from exc
    return str(run_id)


def get_run_state(
    profile: str, run_id: str, *, runner: CommandRunner = default_command_runner,
) -> tuple[str, str | None]:
    """Return ``(life_cycle_state, result_state)`` for a Databricks run."""
    res = runner(_databricks_argv(profile, "jobs", "get-run", str(run_id)))
    if not res.ok:
        raise DatabricksJobError(f"get-run failed: {res.stderr.strip()}")
    try:
        state = json.loads(res.stdout).get("state", {})
    except json.JSONDecodeError as exc:
        raise DatabricksJobError(f"could not parse run state: {exc}") from exc
    return state.get("life_cycle_state", ""), state.get("result_state")


# ---------------------------------------------------------------------------
# Airflow → Databricks parameter contracts (NO password)
# ---------------------------------------------------------------------------

# Keys that must NEVER appear in job parameters passed to Databricks.
_FORBIDDEN_PARAM_KEYS = frozenset({
    "NEON_DB_PASSWORD", "NEON_API_KEY", "DATABRICKS_TOKEN",
    "AWS_SECRET_ACCESS_KEY", "AWS_ACCESS_KEY_ID",
})


def _assert_no_secrets(params: dict[str, str]) -> dict[str, str]:
    leaked = sorted(k for k in params if k in _FORBIDDEN_PARAM_KEYS)
    if leaked:
        raise ValueError(f"refusing to pass secret parameters to Databricks: {leaked}")
    return params


def silver_job_params(
    wheel_path: str, bucket: str, bronze_key: str, silver_output_path: str,
    *, uc_catalog: str, uc_schema: str, uc_volume: str,
    silver_run_id: str | None = None,
    silver_max_reject_fraction: float | str | None = None,
    approx_total_rows: int | str | None = None,
    approx_bytes_per_row: int | str | None = None,
) -> dict[str, str]:
    """Build Silver notebook parameters (production: no fixture counts).

    ``silver_output_path`` MUST be a run-versioned Silver prefix
    (e.g. ``AwsConfig.silver_run_root(run_id)``), never the canonical
    ``.../trajectories/`` directory, so a partial/failed run cannot corrupt the
    current snapshot. ``silver_run_id`` is forwarded so the notebook uses the
    same id for its UC volume run directory and observability stamping.

    ``silver_max_reject_fraction`` (when set) is forwarded as the non-secret
    ``SILVER_MAX_REJECT_FRACTION`` data-quality gate — the maximum tolerated
    fraction of row-value failures before the Silver run fails. The optional
    ``approx_total_rows`` / ``approx_bytes_per_row`` passthroughs size the
    writer's Parquet-object merge backstop (``APPROX_TOTAL_ROWS`` /
    ``APPROX_BYTES_PER_ROW``); each is omitted when ``None``.
    """
    params = {
        "WHEEL_PATH": wheel_path,
        "S3_BUCKET": bucket,
        "BRONZE_KEY": bronze_key,
        "SILVER_OUTPUT_PATH": silver_output_path,
        "UC_CATALOG": uc_catalog,
        "UC_SCHEMA": uc_schema,
        "UC_VOLUME": uc_volume,
    }
    if silver_run_id:
        params["SILVER_RUN_ID"] = silver_run_id
    if silver_max_reject_fraction is not None:
        params["SILVER_MAX_REJECT_FRACTION"] = str(silver_max_reject_fraction)
    if approx_total_rows is not None:
        params["APPROX_TOTAL_ROWS"] = str(approx_total_rows)
    if approx_bytes_per_row is not None:
        params["APPROX_BYTES_PER_ROW"] = str(approx_bytes_per_row)
    return _assert_no_secrets(params)


def gold_job_params(
    wheel_path: str, silver_input_path: str, gold_output_path: str,
) -> dict[str, str]:
    """Build Gold notebook parameters (production: no fixture counts)."""
    return _assert_no_secrets({
        "WHEEL_PATH": wheel_path,
        "SILVER_INPUT_PATH": silver_input_path,
        "GOLD_OUTPUT_PATH": gold_output_path,
    })


def serving_job_params(
    wheel_path: str, gold_input_path: str, *,
    neon_host: str, neon_port: str, neon_db: str, neon_user: str, neon_sslmode: str,
    neon_secret_scope: str, neon_secret_key: str, neon_branch: str,
    load_mode: str = "replace_sources", copy_batch_size: str = "10000",
    allow_production_write: bool = False,
) -> dict[str, str]:
    """Build serving (Gold→Neon) notebook parameters.

    The password is NEVER included — the notebook reads it from the Databricks
    secret scope/key referenced here by name only.  Production writes require
    ``allow_production_write=True`` (mapped to ``ALLOW_PRODUCTION_WRITE``).
    """
    return _assert_no_secrets({
        "WHEEL_PATH": wheel_path,
        "GOLD_INPUT_PATH": gold_input_path,
        "NEON_DB_HOST": neon_host,
        "NEON_DB_PORT": neon_port,
        "NEON_DB_NAME": neon_db,
        "NEON_DB_USER": neon_user,
        "NEON_DB_SSLMODE": neon_sslmode,
        "NEON_SECRET_SCOPE": neon_secret_scope,
        "NEON_SECRET_KEY": neon_secret_key,
        "NEON_BRANCH": neon_branch,
        "LOAD_MODE": load_mode,
        "NEON_COPY_BATCH_SIZE": copy_batch_size,
        "ALLOW_PRODUCTION_WRITE": "true" if allow_production_write else "false",
    })


# ---------------------------------------------------------------------------
# Neon production validation (data plane, dynamic — no fixture counts)
# ---------------------------------------------------------------------------


@dataclass
class NeonProductionValidation:
    """Result of validating Neon serving against Gold metrics."""

    neon_row_count: int
    neon_frame_sum: int
    distinct_grain: int
    gold_row_count: int
    gold_frame_sum: int
    passed_checks: list[str] = field(default_factory=list)
    failed_checks: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return not self.failed_checks


def evaluate_neon_production(
    *, neon_row_count: int, neon_frame_sum: int, distinct_grain: int,
    gold_row_count: int, gold_frame_sum: int,
) -> NeonProductionValidation:
    """Dynamically validate Neon serving against Gold (production gates).

    No fixture-specific expected counts — only runtime relationships:
      * Neon row_count == Gold trajectory_count
      * Neon SUM(frame_count) == Gold SUM(frame_count)
      * grain unique (distinct_grain == neon_row_count)
      * row_count > 0
    """
    result = NeonProductionValidation(
        neon_row_count=neon_row_count, neon_frame_sum=neon_frame_sum,
        distinct_grain=distinct_grain, gold_row_count=gold_row_count,
        gold_frame_sum=gold_frame_sum,
    )

    def check(name: str, ok: bool) -> None:
        (result.passed_checks if ok else result.failed_checks).append(name)

    check("neon_rows_positive", neon_row_count > 0)
    check("neon_rows_eq_gold", neon_row_count == gold_row_count)
    check("neon_frames_eq_gold", neon_frame_sum == gold_frame_sum)
    check("grain_unique", distinct_grain == neon_row_count)
    return result


# ---------------------------------------------------------------------------
# Silver run promotion + retention (run-versioned prefix model)
# ---------------------------------------------------------------------------
#
# Each production Silver run writes to an immutable run prefix
# ``silver/[env/]pneuma/trajectories/runs/<run_id>/``. Promotion is the act of
# pointing the tiny ``_CURRENT`` control object at the validated run_id — NOT a
# copy/rewrite of the Silver data (a billion-row rewrite would double S3 I/O
# and is exactly what this design avoids). Gold is handed the explicit run
# prefix directly, so ``_CURRENT`` is an observability/future-run pointer, not
# a gate the pipeline depends on.
#
# These helpers are deliberately boto3-based and accept an injectable S3 client
# so they unit-test with a fake. They never touch the Silver Parquet data
# itself.


def write_silver_current(
    aws: AwsConfig, run_id: str, *, s3_client=None, region: str | None = None,
) -> str:
    """Promote *run_id* by writing the tiny ``_CURRENT`` control object.

    Writes a single small object (the run_id plus its full s3:// path) to
    ``silver/[env/]pneuma/trajectories/_CURRENT``. This is the ONLY mutation
    promotion performs — the Silver Parquet snapshot is never copied or
    rewritten. The previous ``_CURRENT`` is overwritten atomically by S3.

    Returns the S3 URI of the control object written.
    """
    if not run_id:
        raise ValueError("run_id is required to promote a Silver run")
    import boto3

    client = s3_client or boto3.client("s3", region_name=region or aws.region)
    run_path = aws.silver_run_root(run_id)
    body = f"{run_id}\n{run_path}\n".encode()
    key = aws.silver_current_key()
    client.put_object(Bucket=aws.bucket, Key=key, Body=body)
    log.info("promoted Silver run %s → %s", run_id, aws.silver_current_uri())
    return aws.silver_current_uri()


def read_silver_current(
    aws: AwsConfig, *, s3_client=None, region: str | None = None,
) -> str | None:
    """Return the currently-promoted Silver ``run_id`` from ``_CURRENT``, or None.

    Reads the tiny ``_CURRENT`` control object. Returns the run_id on the first
    line of its body. Returns ``None`` when the object does not exist (no run
    has been promoted yet). Never raises on a missing object.
    """
    import boto3
    from botocore.exceptions import ClientError

    client = s3_client or boto3.client("s3", region_name=region or aws.region)
    key = aws.silver_current_key()
    try:
        obj = client.get_object(Bucket=aws.bucket, Key=key)
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise
    body = obj["Body"].read().decode("utf-8").strip()
    if not body:
        return None
    # First line is the run_id; the optional second line is the full run path.
    return body.splitlines()[0].strip() or None


def resolve_keep_run_id(
    cfg: dict | None, aws: AwsConfig, *, s3_client=None, region: str | None = None,
) -> str | None:
    """Resolve the Silver run_id that cleanup must retain.

    Prefers the run this DAG just promoted — ``cfg["silver_run_id"]`` — so the
    explicit in-flight value wins in a real full run. Falls back to the
    persisted ``_CURRENT`` control object so cleanup is also runnable
    standalone (an Airflow UI single-task test, or a manual tidy-up) without
    an upstream XCom. Returns ``None`` when neither is available — the caller
    then skips cleanup rather than deleting blindly (or crashing with a
    cryptic NoneType error).
    """
    keep = None
    if isinstance(cfg, dict):
        keep = cfg.get("silver_run_id")
    if not keep:
        try:
            keep = read_silver_current(aws, s3_client=s3_client, region=region)
        except Exception as exc:  # noqa: BLE001 — never let a read failure crash cleanup
            log.warning("could not read _CURRENT while resolving keep run: %s", exc)
            keep = None
    return keep


def cleanup_old_silver_runs(
    aws: AwsConfig, keep_run_id: str, *, s3_client=None, region: str | None = None,
) -> list[str]:
    """Delete every Silver run prefix under ``runs/`` except *keep_run_id*.

    Lists the ``runs/`` "directory" (CommonPrefixes with ``/`` delimiter) and
    removes ALL objects under every run prefix whose run_id is not
    *keep_run_id*. This clears both the previous successful snapshot and any
    failed/incomplete run prefixes from this session's retries in a single,
    deterministic pass — without rewriting the retained run.

    Safe to call when only one run exists (no-op). Never touches the
    ``_CURRENT`` control object (it is a sibling of ``runs/``, not inside it).
    Never deletes across the test/prod env boundary: the listing is scoped to
    the production ``runs/`` prefix (or the test one when *aws* is built with
    ``env="test"``).

    Returns the list of removed run_ids.
    """
    if not keep_run_id:
        raise ValueError("keep_run_id is required (the promoted run is retained)")

    import boto3

    client = s3_client or boto3.client("s3", region_name=region or aws.region)
    runs_prefix = aws.silver_key("runs") + "/"
    paginator = client.get_paginator("list_objects_v2")

    # 1. Discover run prefixes (CommonPrefixes via delimiter).
    run_ids: list[str] = []
    for page in paginator.paginate(Bucket=aws.bucket, Prefix=runs_prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []) or []:
            sub = cp.get("Prefix", "")
            # sub looks like "silver/pneuma/trajectories/runs/<run_id>/"
            rid = sub[len(runs_prefix):].rstrip("/")
            if rid and rid != keep_run_id:
                run_ids.append(rid)

    removed: list[str] = []
    for rid in run_ids:
        prefix = f"{runs_prefix}{rid}/"
        # 2. Delete every object under this run prefix.
        keys: list[dict[str, str]] = []
        for page in paginator.paginate(Bucket=aws.bucket, Prefix=prefix):
            for obj in page.get("Contents", []) or []:
                keys.append({"Key": obj["Key"]})
        if not keys:
            continue
        # Batch delete (S3 supports up to 1000 per request).
        for i in range(0, len(keys), 1000):
            client.delete_objects(
                Bucket=aws.bucket, Delete={"Objects": keys[i:i + 1000]}
            )
        removed.append(rid)
        log.info("removed old/failed Silver run prefix: %s (%d object(s))", rid, len(keys))

    if not removed:
        log.info("no old Silver run prefixes to clean up (keeping %s)", keep_run_id)
    else:
        log.info("Silver run cleanup done: kept %s, removed %d run(s)", keep_run_id, len(removed))
    return removed
