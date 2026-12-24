"""V2 production Airflow DAG — full pNEUMA archive, end to end.

    ZENODO_URL → S3 Bronze → Databricks Silver → S3 Silver
      → Databricks Gold → S3 Gold → Neon production → dbt v2_production
      → production validation → drop v2_temp → DAG SUCCESS

Orchestration ONLY. Every task delegates to already-tested, packaged reusable
logic (``traffic_data_elt.databricks.*``, ``traffic_data_elt.config``,
``traffic_data_elt.extract``/``load``) or shells to the pinned CLI tools. No
parser/Silver/Gold/loader/dbt logic lives in this file. XCom carries only small
metadata (paths, run IDs, counts, wheel identity, storage metrics) — never data.

Safety
------
* ``catchup=False`` and ``max_active_runs=1`` (mandatory: the shared ``v2_temp``
  volume is dropped after a successful run; two concurrent runs must never
  share then delete it).
* Production writes require the Neon control-plane preflight AND
  ``ALLOW_PRODUCTION_WRITE=true``.
* The final ``drop_v2_temp_volume`` runs only on ``ALL_SUCCESS`` of every prior
  production gate; a failed run retains ``v2_temp`` for debugging.
* Manual trigger only (``schedule=None``); no recurring production schedule yet.
"""

from __future__ import annotations

import datetime
import os
import sys
from pathlib import Path

from airflow.decorators import dag, task, task_group
from airflow.exceptions import AirflowException
from airflow.utils.trigger_rule import TriggerRule

# ── Make the shared package importable, preferring the LIVE mounted source ────
# The image also carries a pip-installed copy and a baked /opt/airflow/src copy;
# both can be stale relative to the read-only repo bind mount. Put the live
# mounts FIRST on sys.path so DAG tasks always import the current package code
# (e.g. newly added symbols like BronzeTransferConfig) rather than a stale copy.
# Order: env REPO_ROOT/src → packaged mount → repo-relative src → legacy fallback.
_repo_root_env = os.environ.get("REPO_ROOT", "/opt/airflow/repo")
_SRC_CANDIDATES = (
    os.path.join(_repo_root_env, "src"),          # /opt/airflow/repo/src (live)
    "/opt/traffic_data_elt_src",                  # packaged mount (live)
    str(Path(__file__).resolve().parents[3] / "src"),
    "/opt/airflow/src",                           # legacy baked copy (last resort)
)
# Insert in REVERSE so the first candidate ends up highest-priority on sys.path.
for _p in reversed(_SRC_CANDIDATES):
    if os.path.isdir(_p):
        if _p in sys.path:
            sys.path.remove(_p)
        sys.path.insert(0, _p)

from traffic_data_elt.airflow_callbacks import on_pipeline_success, on_task_failure
from traffic_data_elt.config import AwsConfig, NeonConfig
from traffic_data_elt.databricks import bootstrap
from traffic_data_elt.databricks import production_pipeline as pp
from traffic_data_elt.utils import get_logger

log = get_logger(__name__)

DAG_ID = "traffic_data_v2_production"

# ── Non-secret runtime configuration (env-driven; no hardcoded identifiers) ───
DATABRICKS_PROFILE = os.environ.get("DATABRICKS_PROFILE", "DEFAULT")
DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt/traffic_dwh")
REPO_ROOT = os.environ.get("REPO_ROOT", "/opt/airflow")

UC_CATALOG = os.environ.get("UC_CATALOG", "workspace")
UC_SCHEMA = os.environ.get("UC_SCHEMA", "default")
UC_VOLUME = os.environ.get("UC_VOLUME", "v2_temp")
ARTIFACT_VOLUME = os.environ.get("ARTIFACT_VOLUME", "v2_artifacts")
ARTIFACT_PATH = os.environ.get(
    "ARTIFACT_PATH", f"/Volumes/{UC_CATALOG}/{UC_SCHEMA}/{ARTIFACT_VOLUME}/wheels"
)
# Writable location for building the wheel when the versioned artifact is
# missing (REPO_ROOT is mounted read-only in the Airflow container).
WHEEL_BUILD_DIR = os.environ.get("WHEEL_BUILD_DIR", "/tmp/traffic_data_wheel_build")

NEON_SECRET_SCOPE = os.environ.get("NEON_SECRET_SCOPE", "v2-neon")
NEON_SECRET_KEY = os.environ.get("NEON_SECRET_KEY", "db-password")
NEON_COPY_BATCH_SIZE = os.environ.get("NEON_COPY_BATCH_SIZE", "10000")
# NOTE: NEON_LOAD_MODE is read at TASK RUNTIME (see load_neon_production /
# _neon_load_mode) — not as a module-level constant — so edits to v2_cloud/.env
# take effect on the next DAG run without a container restart, matching how the
# Bronze config is loaded.

# Notebook workspace directory + local source dir (deployed by a bootstrap task).
NOTEBOOK_WORKSPACE_DIR = os.environ.get("NOTEBOOK_WORKSPACE_DIR", "/traffic_data")
NOTEBOOKS_DIR = os.environ.get(
    "NOTEBOOKS_DIR", os.path.join(REPO_ROOT, "v2_cloud", "databricks", "notebooks")
)
SILVER_NOTEBOOK = os.environ.get("SILVER_NOTEBOOK", f"{NOTEBOOK_WORKSPACE_DIR}/silver_pipeline")
GOLD_NOTEBOOK = os.environ.get("GOLD_NOTEBOOK", f"{NOTEBOOK_WORKSPACE_DIR}/gold_pipeline")
SERVING_NOTEBOOK = os.environ.get("SERVING_NOTEBOOK", f"{NOTEBOOK_WORKSPACE_DIR}/serving_pipeline")

# Data-quality gate: max fraction of rejected records tolerated in Silver.
SILVER_MAX_REJECT_FRACTION = float(os.environ.get("SILVER_MAX_REJECT_FRACTION", "0.01"))


default_args = {
    "owner": "traffic_data_elt",
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=2),
    "on_failure_callback": on_task_failure,
    "email_on_failure": False,
    "email_on_retry": False,
}


def _poll_databricks_run(run_id: str, *, timeout_min: int = 240) -> None:
    """Block until a Databricks run terminates; raise on non-success."""
    import time

    deadline = time.time() + timeout_min * 60
    while time.time() < deadline:
        life, result = pp.get_run_state(DATABRICKS_PROFILE, run_id)
        if life in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
            if result != "SUCCESS":
                raise AirflowException(
                    f"Databricks run {run_id} finished {life}/{result}"
                )
            return
        time.sleep(30)
    raise AirflowException(f"Databricks run {run_id} timed out after {timeout_min}m")


@dag(
    dag_id=DAG_ID,
    description="V2 production: full pNEUMA archive → S3 → Databricks → Neon → dbt.",
    schedule=None,               # manual trigger only for the first full run
    start_date=datetime.datetime(2025, 1, 1, tzinfo=datetime.timezone.utc),
    catchup=False,
    max_active_runs=1,           # mandatory: shared v2_temp is dropped after success
    default_args=default_args,
    tags=["v2", "production", "pneuma", "databricks", "neon"],
)
def traffic_data_v2_production() -> None:

    # ── Preflight ─────────────────────────────────────────────────────────────
    @task(task_id="preflight_config")
    def preflight_config() -> dict:
        """Validate the runtime layout + required non-secret config; report paths.

        Fails fast (before any Databricks/S3/Neon work) when the environment the
        DAG assumes is not actually present, so a misconfigured deployment is
        caught here with an actionable message rather than deep inside the wheel
        or notebook tasks.
        """
        _validate_runtime_layout()
        aws = AwsConfig.from_env()
        if not aws.zenodo_url:
            raise AirflowException("ZENODO_URL is required for production ingestion.")
        paths = pp.resolve_paths(aws)
        for name, value in paths.as_dict().items():
            if "/test/" in str(value) or str(value).endswith("/test"):
                raise AirflowException(f"production path {name} must not use /test/: {value}")
        wheel_name = bootstrap.versioned_wheel_name(
            _project_version(), bootstrap.resolve_wheel_identity(REPO_ROOT)
        )
        report = {
            **paths.as_dict(),
            "artifact_path": ARTIFACT_PATH,
            "temp_volume": f"{UC_CATALOG}.{UC_SCHEMA}.{UC_VOLUME}",
            "wheel_name": wheel_name,
            "neon_branch": os.environ.get("NEON_BRANCH", ""),
            "dbt_target": _dbt_target(),
        }
        log.info("preflight_config resolved: %s", report)
        return report

    @task(task_id="preflight_databricks")
    def preflight_databricks(cfg: dict) -> dict:
        """Confirm Databricks CLI auth is usable (no secrets printed)."""
        res = bootstrap.default_command_runner(
            bootstrap._databricks_argv(DATABRICKS_PROFILE, "current-user", "me")
        )
        if not res.ok:
            raise AirflowException(f"Databricks auth check failed: {res.stderr.strip()}")
        return cfg

    @task(task_id="preflight_neon_production")
    def preflight_neon_production(cfg: dict) -> dict:
        """Neon control-plane preflight + production write acknowledgement."""
        branch = os.environ.get("NEON_BRANCH", "")
        allow = os.environ.get("ALLOW_PRODUCTION_WRITE", "false").lower() == "true"
        if branch.lower() in ("production", "prod") and not allow:
            raise AirflowException(
                "Refusing production write without ALLOW_PRODUCTION_WRITE=true."
            )
        # Reuse the packaged control-plane preflight script (API key via env only).
        res = bootstrap.default_command_runner(
            [sys.executable, os.path.join(REPO_ROOT, "scripts", "validate_neon_target.py"),
             "--env-file", os.environ.get("V2_ENV_FILE", "v2_cloud/.env")]
        )
        if not res.ok:
            raise AirflowException(f"Neon control-plane preflight failed: {res.stderr.strip()}")
        log.info("Neon production preflight OK for branch=%s", branch)
        return cfg

    # ── Bootstrap Databricks runtime ────────────────────────────────────────────
    @task_group(group_id="bootstrap_databricks_runtime")
    def bootstrap_databricks_runtime(cfg: dict) -> dict:
        @task(task_id="ensure_artifact_volume")
        def ensure_artifact_volume(cfg: dict) -> dict:
            fqn = bootstrap.ensure_artifact_volume(DATABRICKS_PROFILE, ARTIFACT_PATH)
            return {**cfg, "artifact_volume_fqn": fqn}

        @task(task_id="ensure_versioned_wheel")
        def ensure_versioned_wheel(cfg: dict) -> dict:
            result = bootstrap.ensure_versioned_wheel(
                DATABRICKS_PROFILE, ARTIFACT_PATH,
                repo_root=REPO_ROOT, version=_project_version(),
                # REPO_ROOT is mounted read-only in the Airflow container; build
                # into a writable dir so the wheel can be produced when missing.
                build_output_dir=WHEEL_BUILD_DIR,
            )
            return {**cfg, "wheel_path": result.wheel_path,
                    "wheel_name": result.wheel_name, "wheel_reused": result.reused,
                    "git_sha": result.git_sha}

        @task(task_id="ensure_databricks_notebooks")
        def ensure_databricks_notebooks(cfg: dict) -> dict:
            results = bootstrap.ensure_databricks_notebooks(
                DATABRICKS_PROFILE, NOTEBOOKS_DIR,
                workspace_dir=NOTEBOOK_WORKSPACE_DIR,
            )
            return {**cfg, "notebooks": {r.name: r.action for r in results}}

        @task(task_id="ensure_v2_temp")
        def ensure_v2_temp(cfg: dict) -> dict:
            fqn = bootstrap.ensure_temp_volume(
                DATABRICKS_PROFILE, f"{UC_CATALOG}.{UC_SCHEMA}.{UC_VOLUME}"
            )
            return {**cfg, "temp_volume_fqn": fqn}

        # Order: artifact volume → versioned wheel → notebooks → v2_temp.
        return ensure_v2_temp(
            ensure_databricks_notebooks(
                ensure_versioned_wheel(ensure_artifact_volume(cfg))
            )
        )

    # ── Bronze ────────────────────────────────────────────────────────────────
    # Retry strategy for Bronze ingestion (see also default_args.retries=2):
    #   * per-PART HTTP retries (5) live inside BronzeRangedUploader and handle
    #     transient mid-stream failures without re-downloading other parts;
    #   * this small task-level retry count handles worker/process death — each
    #     task retry RESUMES the existing multipart upload from the next missing
    #     part (never from byte zero), so 2 is sufficient and avoids a layered
    #     retry explosion (5 part-retries * N task-retries).
    @task(task_id="ingest_full_bronze", retries=2,
          retry_delay=datetime.timedelta(minutes=1))
    def ingest_full_bronze(cfg: dict) -> dict:
        """Stream ZENODO_URL → S3 Bronze via resumable ranged multipart ingestion.

        Delegates entirely to the packaged, tested
        :class:`traffic_data_elt.load.BronzeRangedUploader`. Behaviour on an
        Airflow task retry (no restart from byte zero):

            completed Bronze object exists & size matches?  → reuse
            valid resumable multipart checkpoint exists?     → resume next part
            otherwise                                        → new upload @ part 1

        A mid-stream network failure only costs the current part; earlier parts
        are preserved in S3 and recorded in the checkpoint. Returns only small
        metadata (no payloads, no checkpoint) for XCom.
        """
        import boto3
        from botocore.config import Config as BotoConfig

        from traffic_data_elt.config import BronzeTransferConfig
        from traffic_data_elt.load import (
            BronzeFatalError,
            BronzeRangedUploader,
        )

        aws = AwsConfig.from_env()
        bronze_cfg = BronzeTransferConfig.from_env()
        # Give botocore retry headroom that complements (not replaces) our
        # per-part logic; keep it modest since the app handles resume.
        boto_client = boto3.client(
            "s3", region_name=aws.region,
            config=BotoConfig(retries={"max_attempts": 3, "mode": "standard"}),
        )
        uploader = BronzeRangedUploader(
            boto_client, cfg["bucket"], config=bronze_cfg,
        )
        try:
            result = uploader.ingest(aws.zenodo_url, cfg["bronze_key"])
        except BronzeFatalError as exc:
            # Non-recoverable (e.g. source size changed, range not honoured).
            raise AirflowException(f"Bronze ingestion failed (non-recoverable): {exc}") from exc

        log.info(
            "Bronze ingest done key=%s disposition=%s object_size=%d parts=%d duration=%.1fs",
            result.key, result.disposition, result.object_size,
            result.parts_count, result.duration_s,
        )
        return {
            **cfg,
            "bronze_bytes": result.object_size,
            "source_size": result.source_size,
            "bronze_decision": result.disposition,
            "bronze_parts": result.parts_count,
            "bronze_duration_s": round(result.duration_s, 1),
        }

    @task(task_id="validate_bronze")
    def validate_bronze(cfg: dict) -> dict:
        aws = AwsConfig.from_env()
        state = pp.inspect_bronze_object(cfg["bucket"], cfg["bronze_key"], region=aws.region)
        if not state.exists or not state.size_bytes:
            raise AirflowException(f"Bronze object invalid: {cfg['bronze_key']} ({state.reason})")
        return cfg

    # ── Silver ──────────────────────────────────────────────────────────────────
    # Run-versioned Silver: each run writes to an immutable prefix
    #   silver/pneuma/trajectories/runs/<silver_run_id>/
    # A fresh silver_run_id is generated per attempt, so a retry never lands on a
    # half-written prefix; failed/old prefixes are reclaimed by the end-of-DAG
    # cleanup task. The previous successful snapshot (pointed to by _CURRENT) is
    # left untouched until the ENTIRE DAG succeeds.
    @task(task_id="run_full_silver")
    def run_full_silver(cfg: dict) -> dict:
        import uuid

        aws = AwsConfig.from_env()
        silver_run_id = "r" + uuid.uuid4().hex[:10]
        silver_run_path = aws.silver_run_root(silver_run_id)
        # The run root is a container; the authoritative passing dataset Gold
        # reads is the _passing/ child. write_silver stages the full parse under
        # _all/ and validate_silver writes _passing/ / _failed/ / _diagnostics/.
        silver_passing_path = aws.silver_passing_root(silver_run_id)
        params = pp.silver_job_params(
            cfg["wheel_path"], cfg["bucket"], cfg["bronze_key"], silver_run_path,
            uc_catalog=UC_CATALOG, uc_schema=UC_SCHEMA, uc_volume=UC_VOLUME,
            silver_run_id=silver_run_id,
            silver_max_reject_fraction=SILVER_MAX_REJECT_FRACTION,
        )
        dbx_run_id = pp.submit_notebook_job(
            DATABRICKS_PROFILE, "v2-prod-silver", SILVER_NOTEBOOK, params
        )
        _poll_databricks_run(dbx_run_id)
        # The notebook itself enforces archive_csv_count == distinct source_file
        # and the Silver invariants; a failure raises → this task fails → Gold
        # never runs and _CURRENT is never written.
        return {**cfg, "silver_run_id": silver_run_id,
                "silver_run_path": silver_run_path,
                "silver_passing_path": silver_passing_path}

    @task(task_id="validate_silver")
    def validate_silver(cfg: dict) -> dict:
        """Cheaply re-confirm the run prefix is a non-empty Silver dataset, then
        promote it via the tiny ``_CURRENT`` control object.

        All heavy validation (row count vs archive, no-null source_file, true
        m/s, schema) runs on Spark INSIDE the notebook — the right layer for a
        billion-row dataset. This Airflow gate only re-reads Parquet METADATA
        (``count_rows`` + schema presence — no row materialisation, no
        ``collect()``) so the Airflow driver memory stays bounded, then promotes
        the validated run with a single small S3 PUT. Promotion never copies or
        rewrites the Silver Parquet snapshot.
        """
        import boto3

        aws = AwsConfig.from_env()
        # Read the authoritative PASSING child, not the run root (the root is a
        # container of _passing/ / _failed/ / _diagnostics/ / _all children).
        passing_path = cfg["silver_passing_path"]
        metrics = _read_parquet_metrics(aws, passing_path)
        if metrics["row_count"] <= 0:
            raise AirflowException(f"Silver passing dataset {passing_path} row_count must be > 0.")
        if not metrics["has_source_file"]:
            raise AirflowException(
                f"Silver passing dataset {passing_path} is missing the source_file "
                f"column — not a valid Silver trajectories dataset."
            )
        # Promote: point _CURRENT at this validated run. Old _CURRENT (previous
        # success) is overwritten; the previous run prefix is retained until
        # the end-of-DAG cleanup.
        pp.write_silver_current(aws, cfg["silver_run_id"],
                                s3_client=boto3.client("s3", region_name=aws.region))
        log.info(
            "Silver run promoted: run_id=%s passing_path=%s rows=%d",
            cfg["silver_run_id"], passing_path, metrics["row_count"],
        )
        return {**cfg, "silver_rows": metrics["row_count"]}

    # ── Gold ────────────────────────────────────────────────────────────────────
    @task(task_id="run_full_gold")
    def run_full_gold(cfg: dict) -> dict:
        # Gold reads EXACTLY the validated Silver _passing/ child, never the run
        # root (a container) nor the parent .../trajectories/ directory — so
        # partial/previous runs, the _all/ staging, _failed/, _diagnostics/, and
        # the _CURRENT control object can never be swept into a Gold read.
        params = pp.gold_job_params(cfg["wheel_path"], cfg["silver_passing_path"], cfg["gold_root"])
        run_id = pp.submit_notebook_job(
            DATABRICKS_PROFILE, "v2-prod-gold", GOLD_NOTEBOOK, params
        )
        _poll_databricks_run(run_id)
        return {**cfg, "gold_run_id": run_id}

    @task(task_id="validate_gold")
    def validate_gold(cfg: dict) -> dict:
        """Dynamic Gold validation incl. frame conservation vs Silver."""
        aws = AwsConfig.from_env()
        metrics = _read_gold_metrics(aws, cfg["gold_root"])
        if metrics["row_count"] <= 0:
            raise AirflowException("Gold row_count must be > 0.")
        if metrics["frame_sum"] != cfg["silver_rows"]:
            raise AirflowException(
                f"frame conservation FAILED: Gold SUM(frame_count)={metrics['frame_sum']} "
                f"!= Silver rows={cfg['silver_rows']}"
            )
        return {**cfg, "gold_rows": metrics["row_count"], "gold_frame_sum": metrics["frame_sum"]}

    # ── Neon production ───────────────────────────────────────────────────────────
    @task(task_id="load_neon_production")
    def load_neon_production(cfg: dict) -> dict:
        neon = NeonConfig.from_env()
        allow = os.environ.get("ALLOW_PRODUCTION_WRITE", "false").lower() == "true"
        params = pp.serving_job_params(
            cfg["wheel_path"], cfg["gold_root"],
            neon_host=neon.host, neon_port=str(neon.port), neon_db=neon.database,
            neon_user=neon.user, neon_sslmode=neon.sslmode,
            neon_secret_scope=NEON_SECRET_SCOPE, neon_secret_key=NEON_SECRET_KEY,
            neon_branch=os.environ.get("NEON_BRANCH", ""),
            load_mode=_neon_load_mode(), copy_batch_size=NEON_COPY_BATCH_SIZE,
            allow_production_write=allow,
        )
        run_id = pp.submit_notebook_job(
            DATABRICKS_PROFILE, "v2-prod-serving", SERVING_NOTEBOOK, params
        )
        _poll_databricks_run(run_id)
        return {**cfg, "serving_run_id": run_id}

    @task(task_id="validate_neon_production")
    def validate_neon_production(cfg: dict) -> dict:
        neon = NeonConfig.from_env()
        m = _read_neon_metrics(neon)
        v = pp.evaluate_neon_production(
            neon_row_count=m["row_count"], neon_frame_sum=m["frame_sum"],
            distinct_grain=m["distinct_grain"],
            gold_row_count=cfg["gold_rows"], gold_frame_sum=cfg["gold_frame_sum"],
        )
        if not v.passed:
            raise AirflowException(f"Neon production validation failed: {v.failed_checks}")
        return {**cfg, "neon_rows": m["row_count"], "neon_frame_sum": m["frame_sum"],
                "neon_total_bytes": m.get("total_bytes")}

    # ── dbt ───────────────────────────────────────────────────────────────────────
    @task(task_id="run_dbt_v2_production")
    def run_dbt_v2_production(cfg: dict) -> dict:
        target = _dbt_target()
        flags = "--log-path /tmp/dbt_logs --target-path /tmp/dbt_target"
        run = bootstrap.default_command_runner(
            ["bash", "-lc",
             f"cd {DBT_PROJECT_DIR} && dbt run --profiles-dir . --target {target} "
             f"--select fct_vehicle_trajectories dim_vehicle_type {flags}"]
        )
        if not run.ok:
            raise AirflowException(f"dbt run failed: {run.stderr.strip() or run.stdout.strip()}")
        test = bootstrap.default_command_runner(
            ["bash", "-lc",
             f"cd {DBT_PROJECT_DIR} && dbt test --profiles-dir . --target {target} "
             f"--select fct_vehicle_trajectories dim_vehicle_type {flags}"]
        )
        if not test.ok:
            raise AirflowException(f"dbt test failed: {test.stderr.strip() or test.stdout.strip()}")
        return {**cfg, "dbt_target": target}

    @task(task_id="validate_dbt_production")
    def validate_dbt_production(cfg: dict) -> dict:
        neon = NeonConfig.from_env()
        fct = _read_scalar(neon, "select count(*) from marts.fct_vehicle_trajectories")
        if fct != cfg["neon_rows"]:
            raise AirflowException(
                f"dbt fact rows {fct} != Neon serving rows {cfg['neon_rows']}"
            )
        return cfg

    # ── Cleanup (ALL_SUCCESS only) ──────────────────────────────────────────────
    # Silver run retention: after the ENTIRE DAG succeeds, keep only the run that
    # _CURRENT points to and remove every other run prefix under runs/ — both the
    # previous successful snapshot and any failed/incomplete prefixes from this
    # session's retries. Runs only on ALL_SUCCESS so a failure midway leaves the
    # previous good snapshot AND the failed run in place for diagnosis. Never
    # rewrites Silver data; the retained run is the one Gold/Neon/dbt just used.
    @task(task_id="cleanup_old_silver_runs", trigger_rule=TriggerRule.ALL_SUCCESS)
    def cleanup_old_silver_runs(cfg: dict | None = None) -> dict:
        """Retain the promoted Silver run; remove every other run prefix.

        Derives the run to keep from ``cfg["silver_run_id"]`` (the run this DAG
        just promoted) and falls back to the persisted ``_CURRENT`` pointer, so
        the task is also runnable as a standalone Airflow UI test without an
        upstream XCom. If neither is available it skips cleanup (success, 0
        removed) rather than deleting blindly or crashing — cleanup is a
        best-effort retention step and must never fail the DAG after the whole
        pipeline has already succeeded.
        """
        import boto3

        aws = AwsConfig.from_env()
        s3 = boto3.client("s3", region_name=aws.region)
        keep = pp.resolve_keep_run_id(cfg, aws, s3_client=s3)
        if not keep:
            log.warning(
                "cleanup_old_silver_runs: no silver_run_id in cfg and no _CURRENT "
                "pointer — nothing identified to retain, skipping cleanup "
                "(0 removed). Run the Silver parse + promotion steps to populate "
                "_CURRENT first."
            )
            return {**(cfg or {}), "silver_runs_removed": 0}
        removed = pp.cleanup_old_silver_runs(aws, keep, s3_client=s3)
        log.info("Silver retention: kept %s, removed %d old/failed run(s)",
                 keep, len(removed))
        return {**(cfg or {}), "silver_runs_removed": len(removed)}

    @task(task_id="drop_v2_temp_volume", trigger_rule=TriggerRule.ALL_SUCCESS)
    def drop_v2_temp_volume(cfg: dict) -> dict:
        res = bootstrap.default_command_runner(
            bootstrap._databricks_argv(
                DATABRICKS_PROFILE, "volumes", "delete",
                f"{UC_CATALOG}.{UC_SCHEMA}.{UC_VOLUME}"
            )
        )
        # Idempotent: a missing volume is acceptable (already gone).
        if not res.ok and "does not exist" not in (res.stderr or "").lower():
            raise AirflowException(f"drop v2_temp failed: {res.stderr.strip()}")
        return cfg

    @task(task_id="verify_v2_temp_removed", trigger_rule=TriggerRule.ALL_SUCCESS)
    def verify_v2_temp_removed(cfg: dict) -> dict:
        res = bootstrap.default_command_runner(
            bootstrap._databricks_argv(
                DATABRICKS_PROFILE, "volumes", "read",
                f"{UC_CATALOG}.{UC_SCHEMA}.{UC_VOLUME}"
            )
        )
        if res.ok:
            raise AirflowException("v2_temp still exists after cleanup — failing DAG.")
        return cfg

    @task(task_id="pipeline_success", on_success_callback=on_pipeline_success,
          trigger_rule=TriggerRule.ALL_SUCCESS)
    def pipeline_success(cfg: dict) -> None:
        log.info("V2 production pipeline complete. Summary: %s", cfg)

    # ── Wiring ──────────────────────────────────────────────────────────────────
    c0 = preflight_config()
    c1 = preflight_databricks(c0)
    c2 = preflight_neon_production(c1)
    boot = bootstrap_databricks_runtime(c2)
    b1 = ingest_full_bronze(boot)
    b2 = validate_bronze(b1)
    s1 = run_full_silver(b2)
    s2 = validate_silver(s1)
    g1 = run_full_gold(s2)
    g2 = validate_gold(g1)
    n1 = load_neon_production(g2)
    n2 = validate_neon_production(n1)
    d1 = run_dbt_v2_production(n2)
    d2 = validate_dbt_production(d1)
    s_cleanup = cleanup_old_silver_runs(d2)
    drop = drop_v2_temp_volume(s_cleanup)
    verify = verify_v2_temp_removed(drop)
    pipeline_success(verify)


# ---------------------------------------------------------------------------
# Module-level helpers (import-safe; used by tasks above)
# ---------------------------------------------------------------------------


def _project_version() -> str:
    """Read the project version from the installed package metadata."""
    try:
        from importlib.metadata import version
        return version("traffic-data-elt")
    except Exception:
        return os.environ.get("PROJECT_VERSION", "0.1.0")


def _validate_runtime_layout() -> None:
    """Fail fast if the runtime layout the DAG depends on is not present.

    The DAG defaults assume the local-Docker deployment layout wired by
    ``v2_cloud/airflow/compose.v2.yaml`` (repo mounted at ``REPO_ROOT``, the dbt
    project and notebook sources reachable underneath). Any other orchestrator
    MUST override the corresponding env vars (``REPO_ROOT``, ``DBT_PROJECT_DIR``,
    ``NOTEBOOKS_DIR``) to point at wherever it stages these inputs — see
    ``v2_cloud/airflow/README.md`` for the per-platform mapping.

    Each check raises :class:`AirflowException` with the offending path, the env
    var that controls it, and how to fix it. No secrets are read or logged.
    """
    problems: list[str] = []

    # 1. REPO_ROOT must exist and contain pyproject.toml (needed to build/version
    #    the wheel when the exact versioned artifact is missing).
    if not os.path.isdir(REPO_ROOT):
        problems.append(
            f"REPO_ROOT={REPO_ROOT!r} is not a directory. Set REPO_ROOT to the "
            f"repository root available to this Airflow runtime (compose.v2.yaml "
            f"mounts it read-only at /opt/airflow/repo)."
        )
    elif not os.path.isfile(os.path.join(REPO_ROOT, "pyproject.toml")):
        problems.append(
            f"pyproject.toml not found under REPO_ROOT={REPO_ROOT!r}. The wheel "
            f"build (ensure_versioned_wheel) needs the project source here. "
            f"Point REPO_ROOT at the repository root."
        )

    # 2. DBT_PROJECT_DIR must exist (run_dbt_v2_production runs dbt here).
    if not os.path.isdir(DBT_PROJECT_DIR):
        problems.append(
            f"DBT_PROJECT_DIR={DBT_PROJECT_DIR!r} is not a directory. Point it at "
            f"the shared dbt project (dbt/traffic_dwh)."
        )
    elif not os.path.isfile(os.path.join(DBT_PROJECT_DIR, "dbt_project.yml")):
        problems.append(
            f"dbt_project.yml not found under DBT_PROJECT_DIR={DBT_PROJECT_DIR!r}."
        )

    # 3. NOTEBOOKS_DIR must exist and contain every notebook the pipeline deploys
    #    (ensure_databricks_notebooks reads them from here).
    if not os.path.isdir(NOTEBOOKS_DIR):
        problems.append(
            f"NOTEBOOKS_DIR={NOTEBOOKS_DIR!r} is not a directory. Point it at the "
            f"V2 notebook sources (v2_cloud/databricks/notebooks)."
        )
    else:
        missing = [
            f"{n}.py" for n in bootstrap.DEFAULT_NOTEBOOKS
            if not os.path.isfile(os.path.join(NOTEBOOKS_DIR, f"{n}.py"))
        ]
        if missing:
            problems.append(
                f"notebook source(s) missing under NOTEBOOKS_DIR={NOTEBOOKS_DIR!r}: "
                f"{missing}"
            )

    if problems:
        raise AirflowException(
            "preflight_config runtime-layout validation failed:\n  - "
            + "\n  - ".join(problems)
        )
    log.info(
        "runtime layout OK (REPO_ROOT=%s, DBT_PROJECT_DIR=%s, NOTEBOOKS_DIR=%s)",
        REPO_ROOT, DBT_PROJECT_DIR, NOTEBOOKS_DIR,
    )


def _dbt_target() -> str:
    """Derive the dbt target from NEON_BRANCH (v2_<branch>)."""
    branch = os.environ.get("NEON_BRANCH", "production")
    return f"v2_{branch}"


def _neon_load_mode() -> str:
    """Return the Neon serving publish mode from ``NEON_LOAD_MODE`` at runtime.

    Read at task runtime (not module import) so edits to ``v2_cloud/.env`` take
    effect on the next DAG run without a container restart. Loads the V2 env
    file first (python-dotenv, ``override=False`` so a shell/container-exported
    value still wins), then reads the var. Defaults to the production-safe
    ``replace_sources``. The serving pipeline validates the value against its
    ``VALID_LOAD_MODES`` and fails fast on an unknown mode.
    """
    try:
        from dotenv import load_dotenv
        load_dotenv(os.environ.get("V2_ENV_FILE", "v2_cloud/.env"), override=False)
    except ImportError:
        pass
    return os.environ.get("NEON_LOAD_MODE", "replace_sources")


def _read_parquet_metrics(aws, silver_path: str) -> dict:
    """Read ONLY Parquet metadata for a Silver run prefix.

    ``count_rows`` and schema inspection read Parquet metadata — no row data is
    materialised, so Airflow driver memory stays bounded regardless of the
    Silver row count. The authoritative data-quality validation (distinct
    source_file vs archive CSV count, no-null source_file, true m/s, schema
    types) runs on Spark inside the notebook; this helper is the cheap
    Airflow-side existence/non-empty gate.
    """
    import pyarrow.dataset as ds
    dataset = ds.dataset(silver_path, format="parquet")
    row_count = dataset.count_rows()
    has_source_file = "source_file" in {f.name for f in dataset.schema}
    return {"row_count": row_count, "has_source_file": has_source_file}


def _read_gold_metrics(aws, gold_path: str) -> dict:
    """Read Gold row_count + SUM(frame_count) via pyarrow."""
    import pyarrow.compute as pc
    import pyarrow.dataset as ds
    dataset = ds.dataset(gold_path, format="parquet")
    table = dataset.to_table(columns=["frame_count"])
    frame_sum = int(pc.sum(table.column("frame_count")).as_py() or 0)
    return {"row_count": dataset.count_rows(), "frame_sum": frame_sum}


def _read_neon_metrics(neon) -> dict:
    """Read Neon serving row_count, SUM(frame_count), distinct grain, sizes."""
    import psycopg

    from traffic_data_elt.databricks.schemas import serving_schema as ss

    fq = ss.qualified_serving_table()
    with psycopg.connect(connect_timeout=30, **neon.conninfo()) as conn, conn.cursor() as cur:
        cur.execute(
            f"select count(*), coalesce(sum(frame_count),0), "
            f"count(distinct (source_file, track_id)) from {fq}"
        )
        rows, frames, grain = cur.fetchone()
        cur.execute(f"select pg_total_relation_size('{fq}')")
        total_bytes = cur.fetchone()[0]
    return {"row_count": int(rows), "frame_sum": int(frames),
            "distinct_grain": int(grain), "total_bytes": int(total_bytes)}


def _read_scalar(neon, sql: str) -> int:
    import psycopg
    with psycopg.connect(connect_timeout=30, **neon.conninfo()) as conn, conn.cursor() as cur:
        cur.execute(sql)
        return int(cur.fetchone()[0])


traffic_data_v2_production()
