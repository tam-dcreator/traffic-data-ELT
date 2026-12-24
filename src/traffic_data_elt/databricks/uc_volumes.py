"""Unity Catalog volume path + lifecycle helpers for V2 Databricks.

Responsibility
--------------
This module owns UC managed-volume *addressing* and *lifecycle*:

- :func:`uc_volume_path` resolves the ``/Volumes/<cat>/<sch>/<vol>`` root from
  explicit arguments or the ``UC_CATALOG`` / ``UC_SCHEMA`` / ``UC_VOLUME``
  environment variables.
- :func:`drop_temp_volume` tears down the temporary working volume (``v2_temp``)
  after a run, refusing to drop the durable artifact volume.

These were previously inlined in ``bronze_reader`` (a reader/extraction module).
They are volume lifecycle — not reading — so they live here where the Databricks
notebook and an Airflow-orchestrated task can import them from a neutral home.
``bronze_reader`` re-exports them for backward compatibility.
"""

from __future__ import annotations

import os
from pathlib import Path

from traffic_data_elt.utils import get_logger

log = get_logger(__name__)

# Default UC volume path components — overridden by environment variables or
# explicit arguments at call time.
_DEFAULT_UC_CATALOG = "workspace"
_DEFAULT_UC_SCHEMA = "default"
_DEFAULT_UC_VOLUME = "v2_temp"

# Volumes that must never be dropped by the temp-teardown helper: the wheel
# artifact volume is durable infrastructure, not per-run scratch space.
_PROTECTED_VOLUMES = frozenset({"v2_artifacts"})


def uc_volume_path(
    catalog: str | None = None,
    schema: str | None = None,
    volume: str | None = None,
) -> Path:
    """Return the root path for the UC managed volume.

    Reads ``UC_CATALOG``, ``UC_SCHEMA``, ``UC_VOLUME`` from the environment
    if explicit values are not provided.

    Returns
    -------
    Path
        e.g. ``Path("/Volumes/workspace/default/v2_temp")``
    """
    cat = catalog or os.environ.get("UC_CATALOG", _DEFAULT_UC_CATALOG)
    sch = schema or os.environ.get("UC_SCHEMA", _DEFAULT_UC_SCHEMA)
    vol = volume or os.environ.get("UC_VOLUME", _DEFAULT_UC_VOLUME)
    return Path(f"/Volumes/{cat}/{sch}/{vol}")


def drop_temp_volume(
    spark,
    catalog: str | None = None,
    schema: str | None = None,
    volume: str | None = None,
) -> str:
    """Drop the temporary UC working volume (``v2_temp``) after a run.

    This is the reusable, packaged form of the teardown that was previously
    inlined in the serving notebook, so both the Databricks notebook and an
    Airflow-orchestrated task can call it identically.

    The catalog/schema/volume default from the ``UC_CATALOG`` / ``UC_SCHEMA`` /
    ``UC_VOLUME`` environment variables (same resolution as
    :func:`uc_volume_path`), so an Airflow DAG only needs to provide a Spark
    session; explicit arguments override the environment.

    Parameters
    ----------
    spark:
        Any object exposing a ``.sql(str)`` method — the Databricks notebook
        ``spark`` session, a Databricks Connect session, or an equivalent
        SQL-executor the DAG supplies. Required (there is no implicit session
        outside a notebook).
    catalog, schema, volume:
        UC volume coordinates. Default from the environment.

    Returns
    -------
    str
        The fully-qualified name of the dropped volume,
        e.g. ``"workspace.default.v2_temp"``.

    Raises
    ------
    ValueError
        If ``spark`` is ``None`` or the resolved volume is a protected
        (durable) volume such as ``v2_artifacts``.
    """
    if spark is None:
        raise ValueError(
            "drop_temp_volume requires a spark/SQL session; none was provided."
        )
    cat = catalog or os.environ.get("UC_CATALOG", _DEFAULT_UC_CATALOG)
    sch = schema or os.environ.get("UC_SCHEMA", _DEFAULT_UC_SCHEMA)
    vol = volume or os.environ.get("UC_VOLUME", _DEFAULT_UC_VOLUME)

    if vol in _PROTECTED_VOLUMES:
        raise ValueError(
            f"refusing to drop protected volume '{vol}': it is durable "
            f"infrastructure, not per-run scratch space."
        )

    fqn = f"{cat}.{sch}.{vol}"
    spark.sql(f"DROP VOLUME IF EXISTS {fqn}")
    log.info("dropped temporary volume %s (recreate before next Silver run)", fqn)
    return fqn
