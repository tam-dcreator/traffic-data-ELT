"""Runtime configuration loaded from environment variables.

All secrets and connection details are read from the environment.
No defaults for credentials — missing required values raise at import time
so misconfiguration is visible immediately rather than failing silently
at runtime.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _require(name: str) -> str:
    """Return the value of an environment variable or raise clearly."""
    value = os.environ.get(name)
    if not value:
        raise OSError(
            f"Required environment variable '{name}' is not set. "
            "Copy .env.example to .env and fill in real values."
        )
    return value


def _optional(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class WarehouseConfig:
    """Connection details for the traffic_dwh database."""

    host: str
    port: int
    database: str
    user: str
    password: str

    @property
    def dsn(self) -> str:
        """psycopg-compatible connection string (no password in logs)."""
        return (
            f"host={self.host} port={self.port} "
            f"dbname={self.database} user={self.user}"
        )

    @property
    def url(self) -> str:
        """SQLAlchemy-style URL. Use only where required — prefer dsn."""
        return (
            f"postgresql+psycopg://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.database}"
        )


@dataclass(frozen=True)
class IngestionConfig:
    """File-level ingestion settings."""

    # Directory where pNEUMA sample CSV files are placed.
    data_dir: str = field(default_factory=lambda: _optional("TRAFFIC_DATA_DIR", "/data/sample"))
    # Maximum rows to process per file; 0 means no limit.
    row_limit: int = field(
        default_factory=lambda: int(_optional("TRAFFIC_INGEST_ROW_LIMIT", "0"))
    )


# Default multipart tuning for boto3 managed transfers.
# 8 MiB chunks / 8 MiB threshold keeps memory bounded during streaming
# uploads of large objects (matches boto3 defaults; exposed for tuning).
_DEFAULT_MULTIPART_CHUNK_BYTES = 8 * 1024 * 1024
_DEFAULT_MULTIPART_THRESHOLD_BYTES = 8 * 1024 * 1024
# Default HTTP streaming chunk size for the remote extractor.
_DEFAULT_HTTP_CHUNK_BYTES = 1 * 1024 * 1024


@dataclass(frozen=True)
class AwsConfig:
    """AWS / S3 settings for the V2 cloud data lake.

    AWS *credentials* are intentionally not stored here.  boto3 resolves
    credentials through its standard provider chain (environment variables,
    shared config/credentials files, or an attached IAM role), so this project
    never handles raw keys directly.

    Only non-secret configuration lives here: region, target bucket, the
    Bronze key prefix, and transfer tuning parameters.
    """

    region: str
    bucket: str
    # Medallion LAYER prefixes (top-level bucket partitions).
    bronze_layer_prefix: str = "bronze"
    silver_layer_prefix: str = "silver"
    gold_layer_prefix: str = "gold"
    # DATASET DATA prefixes (dataset path within each layer).
    bronze_data_prefix: str = "pneuma"
    silver_data_prefix: str = "pneuma/trajectories"
    gold_data_prefix: str = "pneuma/trajectory_summary"
    # Full source-archive URL (Zenodo). Empty unless configured; the Bronze
    # ingestion path requires it, but constructing AwsConfig for Silver/Gold
    # path composition does not.
    zenodo_url: str = ""
    multipart_chunk_bytes: int = _DEFAULT_MULTIPART_CHUNK_BYTES
    multipart_threshold_bytes: int = _DEFAULT_MULTIPART_THRESHOLD_BYTES
    http_chunk_bytes: int = _DEFAULT_HTTP_CHUNK_BYTES

    @classmethod
    def from_env(cls, dotenv_path: str = "v2_cloud/.env") -> AwsConfig:
        """Build AwsConfig from the current process environment.

        Attempts to load *dotenv_path* before reading env vars so that
        ``v2_cloud/.env`` is picked up automatically without requiring the
        caller to pre-export variables.  Shell-exported values take precedence
        (``override=False``), so CI and container environments are unaffected.
        ``python-dotenv`` is optional; if it is not installed the method falls
        back silently to the ambient environment.

        Environment contract (unambiguous LAYER + DATA prefixes)
        --------------------------------------------------------
        Required:
            AWS_REGION            e.g. us-east-2
            S3_BUCKET             existing bucket name (never created here)

        Optional (medallion LAYER prefixes — top-level bucket partitions):
            S3_BRONZE_LAYER_PREFIX         (default: bronze)
            S3_SILVER_LAYER_PREFIX         (default: silver)
            S3_GOLD_LAYER_PREFIX           (default: gold)

        Optional (DATASET DATA prefixes — dataset path within each layer):
            S3_BRONZE_DATA_PREFIX          (default: pneuma)
            S3_SILVER_DATA_PREFIX          (default: pneuma/trajectories)
            S3_GOLD_DATA_PREFIX            (default: pneuma/trajectory_summary)

        Optional (ingestion + transfer tuning):
            ZENODO_URL                     (default: "")
            S3_MULTIPART_CHUNK_BYTES       (default: 8 MiB)
            S3_MULTIPART_THRESHOLD_BYTES   (default: 8 MiB)
            HTTP_STREAM_CHUNK_BYTES        (default: 1 MiB)

        This is the single, unambiguous prefix contract — the earlier flat
        ``S3_BRONZE_PREFIX`` / ``S3_SILVER_PREFIX`` / ``S3_GOLD_PREFIX`` names
        have been removed to avoid two competing conventions.
        """
        try:
            from dotenv import load_dotenv

            if dotenv_path is not None:
                load_dotenv(dotenv_path, override=False)
        except ImportError:
            print("Python-dotenv not installed,using system env variables")
            # python-dotenv not installed; rely on ambient environment

        return cls(
            region=_require("AWS_REGION"),
            bucket=_require("S3_BUCKET"),
            bronze_layer_prefix=_optional("S3_BRONZE_LAYER_PREFIX", "bronze"),
            silver_layer_prefix=_optional("S3_SILVER_LAYER_PREFIX", "silver"),
            gold_layer_prefix=_optional("S3_GOLD_LAYER_PREFIX", "gold"),
            bronze_data_prefix=_optional("S3_BRONZE_DATA_PREFIX", "pneuma"),
            silver_data_prefix=_optional(
                "S3_SILVER_DATA_PREFIX", "pneuma/trajectories"
            ),
            gold_data_prefix=_optional(
                "S3_GOLD_DATA_PREFIX", "pneuma/trajectory_summary"
            ),
            zenodo_url=_optional("ZENODO_URL", ""),
            multipart_chunk_bytes=int(
                _optional(
                    "S3_MULTIPART_CHUNK_BYTES", str(_DEFAULT_MULTIPART_CHUNK_BYTES)
                )
            ),
            multipart_threshold_bytes=int(
                _optional(
                    "S3_MULTIPART_THRESHOLD_BYTES",
                    str(_DEFAULT_MULTIPART_THRESHOLD_BYTES),
                )
            ),
            http_chunk_bytes=int(
                _optional("HTTP_STREAM_CHUNK_BYTES", str(_DEFAULT_HTTP_CHUNK_BYTES))
            ),
        )

    # ── S3 object keys (LAYER + DATA + extra parts) ───────────────────────────
    def bronze_key(self, *parts: str, env: str | None = None) -> str:
        """Construct an S3 object key under ``<bronze_layer>/[env/]<bronze_data>``.

        Examples::

            bronze_key("pnemas.zip")              → "bronze/pneuma/pnemas.zip"
            bronze_key("x.zip", env="test")       → "bronze/test/pneuma/x.zip"

        The optional *env* segment sits between the layer and data prefixes, so
        test artefacts are siblings of production Bronze objects. Bronze is read
        as a single explicit object (not a recursive scan), so this is mainly for
        consistency and tidy separation rather than avoiding a read overlap.
        """
        return self._build_key(
            self.bronze_layer_prefix, env, self.bronze_data_prefix, *parts
        )

    def silver_key(self, *parts: str, env: str | None = None) -> str:
        """Construct an S3 object key under ``<silver_layer>/[env/]<silver_data>``.

        Examples::

            silver_key()                    → "silver/pneuma/trajectories"
            silver_key(env="test")          → "silver/test/pneuma/trajectories"

        Test/prod isolation
        -------------------
        When *env* is given (e.g. ``"test"``) the environment segment is placed
        **directly after the layer prefix and before the data prefix**, making
        test output a *sibling* of production data rather than a child of the
        production leaf. A recursive Spark read of the production Silver root
        (``silver/pneuma/trajectories``) therefore can never glob the test
        subtree (``silver/test/pneuma/trajectories``). Production omits *env*
        so its paths stay exactly as before.
        """
        return self._build_key(
            self.silver_layer_prefix, env, self.silver_data_prefix, *parts
        )

    def gold_key(self, *parts: str, env: str | None = None) -> str:
        """Construct an S3 object key under ``<gold_layer>/[env/]<gold_data>``.

        Examples::

            gold_key()             → "gold/pneuma/trajectory_summary"
            gold_key(env="test")   → "gold/test/pneuma/trajectory_summary"

        See :meth:`silver_key` for the test/prod isolation rationale — the
        *env* segment sits between the layer prefix and the data prefix so
        test data is a sibling of, never nested under, production data.
        """
        return self._build_key(
            self.gold_layer_prefix, env, self.gold_data_prefix, *parts
        )

    # ── Canonical s3:// roots (single source of path composition) ─────────────
    def s3_uri(self, key: str) -> str:
        """Return the full ``s3://<bucket>/<key>`` URI for a normalised key."""
        return f"s3://{self.bucket}/{key}"

    def bronze_root(self, *parts: str) -> str:
        """Full ``s3://`` root for Bronze data, e.g. ``s3://<bucket>/bronze/pneuma``."""
        return self.s3_uri(self.bronze_key(*parts))

    def silver_root(self, *parts: str, env: str | None = None) -> str:
        """Full ``s3://`` root for Silver data,
        e.g. ``s3://<bucket>/silver/pneuma/trajectories``.

        Pass ``env="test"`` for the isolated sibling test root
        (``s3://<bucket>/silver/test/pneuma/trajectories``)."""
        return self.s3_uri(self.silver_key(*parts, env=env))

    def gold_root(self, *parts: str, env: str | None = None) -> str:
        """Full ``s3://`` root for Gold data,
        e.g. ``s3://<bucket>/gold/pneuma/trajectory_summary``.

        Pass ``env="test"`` for the isolated sibling test root
        (``s3://<bucket>/gold/test/pneuma/trajectory_summary``)."""
        return self.s3_uri(self.gold_key(*parts, env=env))

    # ── Run-versioned Silver prefixes ─────────────────────────────────────────
    # A production Silver run writes to an immutable, run-scoped prefix under the
    # data root: ``silver/[env/]pneuma/trajectories/runs/<run_id>/``. Each run is
    # a self-contained snapshot; Gold reads exactly one validated run prefix
    # (never the parent ``.../trajectories/`` directory, which could otherwise
    # glob partial runs, previous runs, the ``_CURRENT`` control object, or the
    # sibling ``test`` env). ``runs`` sits *inside* the data leaf on purpose so
    # the test/prod env isolation (env segment before the data prefix) still
    # applies unchanged.

    def silver_run_key(self, run_id: str, *parts: str, env: str | None = None) -> str:
        """S3 key for a run-scoped Silver prefix.

        ``silver_run_key("abc123")`` → ``"silver/pneuma/trajectories/runs/abc123"``.
        """
        if not run_id:
            raise ValueError("run_id is required for a Silver run prefix")
        return self.silver_key("runs", run_id, *parts, env=env)

    def silver_run_root(self, run_id: str, *parts: str, env: str | None = None) -> str:
        """Full ``s3://`` root for a run-scoped Silver prefix.

        ``silver_run_root("abc123")`` →
        ``"s3://<bucket>/silver/pneuma/trajectories/runs/abc123"``.

        NOTE: the run root is a CONTAINER, never an authoritative dataset. The
        three-way split writes to CHILDREN of this root (``_passing/``,
        ``_failed/``, ``_diagnostics/``) plus the ``_all/`` staging child, so no
        write ever overwrites the run root itself (an in-place overwrite of this
        directory would wipe its children — the bug that corrupted _failed/ and
        _diagnostics/). Gold reads :meth:`silver_passing_root`, not this root.
        """
        return self.s3_uri(self.silver_run_key(run_id, *parts, env=env))

    def silver_staging_root(self, run_id: str, env: str | None = None) -> str:
        """Full ``s3://`` root for the run's ``_all/`` staging child.

        ``write_silver`` writes the full parsed dataset here (``runs/<id>/_all/``);
        ``validate_silver`` reads it and writes the split children. Underscore-
        prefixed so Gold/pyarrow ignore it; cleaned after a successful split to
        reclaim storage.

        ``silver_staging_root("abc123")`` →
        ``"s3://<bucket>/silver/pneuma/trajectories/runs/abc123/_all"``.
        """
        return self.s3_uri(self.silver_run_key(run_id, "_all", env=env))

    def silver_passing_root(self, run_id: str, env: str | None = None) -> str:
        """Full ``s3://`` root for the run's AUTHORITATIVE passing dataset.

        This is the ``_passing/`` child Gold reads — rows that passed every
        row-value check. It is a child of the run root (never the run root
        itself), so writing it cannot overwrite the sibling ``_failed/`` /
        ``_diagnostics/`` / ``_all/`` children.

        ``silver_passing_root("abc123")`` →
        ``"s3://<bucket>/silver/pneuma/trajectories/runs/abc123/_passing"``.
        """
        return self.s3_uri(self.silver_run_key(run_id, "_passing", env=env))

    def silver_current_key(self, env: str | None = None) -> str:
        """S3 key of the tiny ``_CURRENT`` control object naming the promoted run.

        ``silver_current_key()`` → ``"silver/pneuma/trajectories/_CURRENT"``.

        It holds the ``run_id`` (or full run path) of the last successfully
        promoted Silver snapshot. It is a single small object, never Parquet, so
        Gold must read the explicit run prefix and never the parent directory.
        """
        return self.silver_key("_CURRENT", env=env)

    def silver_current_uri(self, env: str | None = None) -> str:
        """Full ``s3://`` URI of the ``_CURRENT`` control object."""
        return self.s3_uri(self.silver_current_key(env=env))

    def _build_key(self, *parts: str) -> str:
        """Construct an S3 key from ordered path parts.

        Splits every part on ``/`` to flatten pre-joined segments, drops empty
        segments, and joins with a single ``/`` — so inputs like ``"bronze/"``,
        ``"/pneuma/"``, ``""`` can never produce ``bronze//pneuma``. This is the
        one canonical slash-normalising composer; DAGs, notebooks, and modules
        must not rebuild path strings independently.
        """
        segments: list[str] = []
        for raw in parts:
            if raw is None:
                continue
            for seg in str(raw).strip("/").split("/"):
                if seg:
                    segments.append(seg)
        if not segments:
            raise ValueError("key requires at least one non-empty segment")
        return "/".join(segments)


@dataclass(frozen=True)
class BronzeTransferConfig:
    """Tuning for the resumable ranged-multipart Bronze ingestion.

    These control the HTTP Range GET → S3 UploadPart transfer that streams the
    large source archive into S3 Bronze part-by-part, so a mid-stream network
    failure only costs one part rather than the whole multi-hour transfer.

    None of these are secrets.

    Timeout semantics
    -----------------
    ``connect_timeout_s`` bounds establishing the TCP/TLS connection.
    ``read_timeout_s`` is the **inactivity** timeout: the maximum time to wait
    for the next chunk of body bytes, NOT a deadline for the whole part. A part
    can take much longer than ``read_timeout_s`` to download as long as bytes
    keep arriving. The old code used a single 30 s ``timeout`` for the whole
    multi-GB stream; here the read timeout applies per-chunk of a bounded part.
    """

    # S3 multipart / HTTP range part size, in MiB. 512 MiB → 30 parts for the
    # ~15.76 GB pNEUMA archive (final part short). S3 requires 5 MiB ≤ part
    # ≤ 5 GiB (except the last part) and ≤ 10,000 parts.
    part_size_mib: int = 512
    # Per-part independent retry budget (a single part is retried this many
    # times before the transfer fails; other completed parts are preserved).
    part_retries: int = 5
    # HTTP connect timeout (seconds) for each ranged GET.
    connect_timeout_s: float = 30.0
    # HTTP read/inactivity timeout (seconds): max wait for the next body chunk.
    read_timeout_s: float = 120.0
    # HTTP/S3 part concurrency. Kept at 1 for reliability + Zenodo rate limits.
    concurrency: int = 1
    # Byte size of the bounded chunks streamed from the HTTP body into the
    # per-part spooled buffer (never a full 512 MiB Python bytes object).
    http_chunk_bytes: int = 8 * 1024 * 1024  # 8 MiB

    @property
    def part_size_bytes(self) -> int:
        """Part size in bytes (``part_size_mib`` * 1 MiB)."""
        return self.part_size_mib * 1024 * 1024

    @classmethod
    def from_env(cls, dotenv_path: str = "v2_cloud/.env") -> BronzeTransferConfig:
        """Build from environment (loads ``v2_cloud/.env`` when present).

        Environment (all optional; defaults shown):
            BRONZE_MULTIPART_PART_SIZE_MIB        (default: 512)
            BRONZE_HTTP_PART_RETRIES              (default: 5)
            BRONZE_HTTP_CONNECT_TIMEOUT_SECONDS   (default: 30)
            BRONZE_HTTP_READ_TIMEOUT_SECONDS      (default: 120)
            BRONZE_HTTP_CONCURRENCY               (default: 1)
            BRONZE_HTTP_CHUNK_BYTES               (default: 8388608 = 8 MiB)
        """
        try:
            from dotenv import load_dotenv

            if dotenv_path is not None:
                load_dotenv(dotenv_path, override=False)
        except ImportError:
            pass  # rely on ambient environment

        part_size_mib = int(_optional("BRONZE_MULTIPART_PART_SIZE_MIB", "512"))
        if part_size_mib < 5:
            raise ValueError(
                "BRONZE_MULTIPART_PART_SIZE_MIB must be >= 5 (S3 minimum part size)"
            )
        concurrency = int(_optional("BRONZE_HTTP_CONCURRENCY", "1"))
        return cls(
            part_size_mib=part_size_mib,
            part_retries=int(_optional("BRONZE_HTTP_PART_RETRIES", "5")),
            connect_timeout_s=float(
                _optional("BRONZE_HTTP_CONNECT_TIMEOUT_SECONDS", "30")
            ),
            read_timeout_s=float(
                _optional("BRONZE_HTTP_READ_TIMEOUT_SECONDS", "120")
            ),
            concurrency=max(1, concurrency),
            http_chunk_bytes=int(
                _optional("BRONZE_HTTP_CHUNK_BYTES", str(8 * 1024 * 1024))
            ),
        )


@dataclass(frozen=True)
class NeonConfig:
    """Connection details for the Neon serving PostgreSQL database (V2).

    This is the **data-plane** connection (psycopg / dbt / the Databricks
    loader).  It is deliberately separate from ``NEON_API_KEY`` — the Neon
    control-plane API key used by the ``neon`` CLI for project/branch/endpoint
    operations.  The API key must never be used as a PostgreSQL password.

    Only non-secret fields are exposed via :pyattr:`dsn`; the password is never
    included in string representations, DSNs, or logs.  Retrieve values with
    :meth:`conninfo` (a kwargs dict for ``psycopg.connect``) when a connection
    is actually needed.
    """

    host: str
    port: int
    database: str
    user: str
    password: str
    sslmode: str = "require"

    @classmethod
    def from_env(cls, dotenv_path: str = "v2_cloud/.env") -> NeonConfig:
        """Build NeonConfig from the environment (loads ``v2_cloud/.env``).

        Required:
            NEON_DB_HOST
            NEON_DB_NAME
            NEON_DB_USER
            NEON_DB_PASSWORD

        Optional (with defaults):
            NEON_DB_PORT      (default: 5432)
            NEON_DB_SSLMODE   (default: require)

        Shell-exported values take precedence over the dotenv file
        (``override=False``), matching :meth:`AwsConfig.from_env`.
        """
        try:
            from dotenv import load_dotenv

            if dotenv_path is not None:
                load_dotenv(dotenv_path, override=False)
        except ImportError:
            print("Python-dotenv not installed,using system env variables")
            # python-dotenv not installed; rely on ambient environment

        return cls(
            host=_require("NEON_DB_HOST"),
            port=int(_optional("NEON_DB_PORT", "5432")),
            database=_require("NEON_DB_NAME"),
            user=_require("NEON_DB_USER"),
            password=_require("NEON_DB_PASSWORD"),
            sslmode=_optional("NEON_DB_SSLMODE", "require"),
        )

    @property
    def dsn(self) -> str:
        """psycopg-style DSN **without** the password (safe to log)."""
        return (
            f"host={self.host} port={self.port} dbname={self.database} "
            f"user={self.user} sslmode={self.sslmode}"
        )

    def conninfo(self) -> dict:
        """Return kwargs for ``psycopg.connect`` (includes the password).

        The returned dict contains the secret — never log or print it.
        """
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.database,
            "user": self.user,
            "password": self.password,
            "sslmode": self.sslmode,
        }

    def __repr__(self) -> str:  # never leak the password in reprs / tracebacks
        return (
            f"NeonConfig(host={self.host!r}, port={self.port!r}, "
            f"database={self.database!r}, user={self.user!r}, "
            f"sslmode={self.sslmode!r}, password=<redacted>)"
        )


@dataclass(frozen=True)
class Settings:
    """Top-level settings object.  Instantiate once per process."""

    warehouse: WarehouseConfig
    ingestion: IngestionConfig

    @classmethod
    def from_env(cls) -> Settings:
        """Build Settings from the current process environment."""
        warehouse = WarehouseConfig(
            host=_optional("TRAFFIC_DB_HOST", "postgres"),
            port=int(_optional("TRAFFIC_DB_PORT", "5432")),
            database=_require("TRAFFIC_DB_NAME"),
            user=_require("TRAFFIC_DB_USER"),
            password=_require("TRAFFIC_DB_PASSWORD"),
        )
        ingestion = IngestionConfig()
        return cls(warehouse=warehouse, ingestion=ingestion)
