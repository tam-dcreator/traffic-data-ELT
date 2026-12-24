"""Bronze archive reader for V2 Databricks / Spark processing.

Responsibility
--------------
This module handles everything between S3 Bronze and the shared pNEUMA parser:

1. Locate the Bronze ZIP object on S3.
2. Copy it into the configured Unity Catalog managed volume run directory.
3. Inspect the ZIP contents.
4. Extract the target pNEUMA CSV into the run directory.
5. Expose the extracted file path to the caller (``silver_writer``).
6. Provide explicit, observable cleanup after Silver validation succeeds.

Temporary storage
-----------------
All working files are placed under a UC-managed volume path::

    /Volumes/<catalog>/<schema>/<volume>/runs/<run_id>/
    ├── source/
    │   └── <archive>.zip
    └── extracted/
        └── pnemas.csv

The volume path is configured via environment variables (see :func:`uc_volume_path`)
or supplied directly via the ``volume_base_path`` parameter.

This directory is **not** part of the durable architecture.  The caller
invokes :meth:`BronzeArchive.cleanup` only after Silver has been written and
validated, which removes both the ZIP and the extracted CSV and their
containing run directory.

Design constraints
------------------
- Extracted CSVs are **never** written back to S3 Bronze.
- Cleanup is caller-controlled so a failed run leaves files for diagnosis.
- Archive handling is separate from parser logic.
- ``tmp_dir`` parameter (legacy/testing) overrides the UC volume path so
  existing tests continue to pass without modification.
"""

from __future__ import annotations

import shutil
import uuid
import zipfile
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING

import boto3

from traffic_data_elt.databricks.uc_volumes import (  # noqa: F401 - re-exported for BC
    drop_temp_volume,
    uc_volume_path,
)
from traffic_data_elt.utils import get_logger

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

log = get_logger(__name__)

# A copy function fetches an S3 object to a local (POSIX) destination path.
# Signature: (bucket, key, dest_path) -> None
CopyFn = Callable[[str, str, str], None]

# Sentinel file written into an extraction directory ONLY after every CSV
# member has been extracted. Its presence (plus a passing validity check)
# proves a prior extraction completed, so a rerun can reuse it instead of
# re-extracting. The first line holds the expected member count; the remaining
# lines hold the expected CSV basenames, one per line.
EXTRACT_COMPLETE_MARKER = "_EXTRACT_COMPLETE"


class BronzeReaderError(RuntimeError):
    """Raised when the Bronze reader cannot complete a required step."""


# ---------------------------------------------------------------------------
# Copy-function adapters
# ---------------------------------------------------------------------------


def _boto3_copy_fn(client: S3Client) -> CopyFn:
    """Return a copy function that downloads via a boto3 S3 client.

    Used for local development and the opt-in integration test where boto3
    credentials are available through the standard provider chain.
    """
    def _copy(bucket: str, key: str, dest_path: str) -> None:
        client.download_file(bucket, key, dest_path)

    return _copy


def dbutils_copy_fn(dbutils) -> CopyFn:
    """Return a copy function that uses ``dbutils.fs.cp`` for S3 access.

    On Databricks serverless compute boto3 has no credentials.  ``dbutils.fs``
    reads S3 through the Unity Catalog external-location / storage credential,
    so this adapter should be used inside Databricks notebooks::

        from traffic_data_elt.databricks.bronze_reader import download_and_extract, dbutils_copy_fn
        archive = download_and_extract(
            bucket=..., bronze_key=...,
            copy_fn=dbutils_copy_fn(dbutils),
        )

    UC volume paths (``/Volumes/...``) are addressed directly in the
    ``dbutils.fs`` namespace — **without** the ``file:`` scheme, which is
    blocked on serverless shared-UC compute.  Other local destinations fall
    back to the ``file:`` scheme.
    """
    def _copy(bucket: str, key: str, dest_path: str) -> None:
        src = f"s3://{bucket}/{key}"
        if dest_path.startswith(("/Volumes/", "dbfs:")):
            # UC volume / DBFS namespace path — use as-is.
            dst = dest_path
        elif dest_path.startswith("file:"):
            dst = dest_path
        else:
            dst = f"file:{dest_path}"
        dbutils.fs.cp(src, dst)

    return _copy


@dataclass
class BronzeArchive:
    """State object for a single downloaded-and-extracted Bronze archive.

    Do not construct directly; use :func:`download_and_extract`.

    Attributes
    ----------
    bucket:
        S3 bucket the ZIP was sourced from.
    bronze_key:
        S3 object key of the Bronze ZIP
        (e.g. ``bronze/pneuma/pNEUMA_dataset.zip``).
    run_dir:
        Root run directory inside the UC volume (or legacy tmp dir).
        Removed entirely during :meth:`cleanup`.
    local_zip_path:
        Path to the downloaded ZIP inside ``run_dir/source/``.
    extracted_csv_paths:
        Paths to **every** extracted pNEUMA CSV inside ``run_dir/extracted/``.
        The pNEUMA archive holds one CSV per drone/session, so this list has
        one entry per source file — all of which must reach Silver.
    zip_members:
        The ZIP member names that were extracted, aligned with
        ``extracted_csv_paths`` (e.g. ``["d1.csv", "d2.csv"]``).
    extracted_csv_path:
        Backward-compatible convenience: the first extracted CSV path. Prefer
        iterating ``extracted_csv_paths`` so no source file is dropped.
    zip_member:
        Backward-compatible convenience: the first extracted member name.
    extract_dir:
        The directory the CSVs were extracted into. In the non-legacy path
        this is the stable, archive-keyed ``extracted/<archive>/`` directory
        that is reused across reruns and removed only at full-pipeline success
        via the ``v2_temp`` volume drop. ``None`` for the legacy ``tmp_dir``
        layout, which restores the original :meth:`cleanup` behaviour.
    reused_extraction:
        ``True`` when a prior, proven-complete extraction was reused instead of
        re-extracting; ``False`` when a fresh extraction was performed.
    """

    bucket: str
    bronze_key: str
    run_dir: Path
    local_zip_path: Path
    extracted_csv_paths: list[Path]
    zip_members: list[str]
    extract_dir: Path | None = None
    reused_extraction: bool = False
    _cleaned_up: bool = field(default=False, init=False, repr=False)

    # ------------------------------------------------------------------
    # Backward-compatible single-file accessors
    # ------------------------------------------------------------------

    @property
    def extracted_csv_path(self) -> Path:
        """First extracted CSV path (single-file convenience accessor)."""
        return self.extracted_csv_paths[0]

    @property
    def zip_member(self) -> str:
        """First extracted ZIP member name (single-file convenience accessor)."""
        return self.zip_members[0]

    @property
    def csv_count(self) -> int:
        """Number of CSV members extracted from the archive."""
        return len(self.extracted_csv_paths)

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def cleanup(self) -> None:
        """Remove the per-run ZIP and run directory from the volume.

        Should be called only after Silver has been written **and** validated.
        Safe to call multiple times (subsequent calls are no-ops and logged).

        Shared extraction retention
        ---------------------------
        When :attr:`extract_dir` is set (the non-legacy path), the extracted
        CSVs live in a stable, archive-keyed ``extracted/<archive>/`` directory
        that is *deliberately* retained here. It is removed only at
        full-pipeline success via the ``v2_temp`` volume drop
        (:func:`traffic_data_elt.databricks.uc_volumes.drop_temp_volume`), so
        surviving CSVs after any failure signal a rerun and let the next run
        reuse the extraction. Any extracted CSV / run-dir path that lies under
        :attr:`extract_dir` is therefore skipped by this method.

        When :attr:`extract_dir` is ``None`` (the legacy ``tmp_dir`` layout),
        behaviour is unchanged: the extracted CSVs, the ZIP, and the run
        directory are all removed.

        Removes (subject to the retention rule above), in order:
        1. Extracted CSV(s) not under the shared extraction dir
        2. Downloaded ZIP
        3. Now-empty sub-directories (``extracted/`` and ``source/``)
        4. Run root directory (if empty)
        """
        if self._cleaned_up:
            log.info("cleanup already completed for %s — skipping", self.bronze_key)
            return

        removed: list[str] = []

        # Remove files first: every extracted CSV (unless shared), then the ZIP.
        for path in (*self.extracted_csv_paths, self.local_zip_path):
            if self._is_under_extract_dir(path):
                # Shared extraction — retained for rerun reuse.
                continue
            if path.exists():
                path.unlink()
                removed.append(str(path))
                log.info("removed temporary file: %s", path)
            else:
                log.warning("cleanup: path not found (already removed?): %s", path)

        # Remove now-empty sub-directories (extracted/ and source/), skipping
        # any directory that is the shared extraction dir (or inside it).
        subdirs = {p.parent for p in self.extracted_csv_paths}
        subdirs.add(self.local_zip_path.parent)
        for subdir in subdirs:
            if self._is_under_extract_dir(subdir):
                continue
            _try_rmdir(subdir)

        # Remove run root directory (unless it is / contains the shared
        # extraction dir, in which case rmdir would fail on the non-empty dir
        # and is simply skipped).
        if not self._is_under_extract_dir(self.run_dir):
            _try_rmdir(self.run_dir)

        self._cleaned_up = True
        log.info(
            "cleanup complete for bronze_key=%s run_dir=%s — removed %d file(s)"
            " (shared extraction retained: %s)",
            self.bronze_key,
            self.run_dir,
            len(removed),
            self.extract_dir if self.extract_dir is not None else "n/a",
        )

    def _is_under_extract_dir(self, path: Path) -> bool:
        """True when *path* is the shared extraction dir or lives inside it.

        Always ``False`` when :attr:`extract_dir` is ``None`` (legacy layout),
        so legacy cleanup behaviour is byte-for-byte unchanged.
        """
        if self.extract_dir is None:
            return False
        if path == self.extract_dir:
            return True
        return self.extract_dir in path.parents

    @property
    def is_cleaned_up(self) -> bool:
        """True after :meth:`cleanup` has been called successfully."""
        return self._cleaned_up


# ---------------------------------------------------------------------------
# UC volume path helpers
# ---------------------------------------------------------------------------
# uc_volume_path and drop_temp_volume now live in the neutral
# ``traffic_data_elt.databricks.uc_volumes`` module (volume lifecycle is not a
# reader concern). They are re-exported here for backward compatibility so
# existing imports ``from ...bronze_reader import uc_volume_path, drop_temp_volume``
# keep working.


def extraction_dir(volume_root: Path, bronze_key: str) -> Path:
    """Return the stable, archive-keyed extraction directory.

    Extraction targets ``<volume_root>/extracted/<archive-basename>/`` rather
    than a per-run ``runs/<run_id>/extracted/`` directory, so successive reruns
    of the same archive share one extraction and a prior complete extraction
    can be reused.
    """
    return volume_root / "extracted" / Path(bronze_key).name


def write_extract_marker(extract_dir: Path, members: list[str]) -> None:
    """Write the extraction-complete marker for *extract_dir*.

    Format: the member count on line 1, then each member basename on its own
    line. Written only after every CSV member has been extracted.
    """
    names = [Path(m).name for m in members]
    lines = [str(len(names)), *names]
    (extract_dir / EXTRACT_COMPLETE_MARKER).write_text("\n".join(lines) + "\n")


def read_extract_marker(extract_dir: Path) -> tuple[int, list[str]] | None:
    """Read the extraction-complete marker from *extract_dir*.

    Returns ``(count, names)`` on success, or ``None`` when the marker is
    absent or unparseable (e.g. empty, or a non-integer count line).
    """
    marker = extract_dir / EXTRACT_COMPLETE_MARKER
    if not marker.exists():
        return None
    try:
        raw = marker.read_text().splitlines()
    except OSError:
        return None
    if not raw:
        return None
    try:
        count = int(raw[0].strip())
    except ValueError:
        return None
    names = [line.strip() for line in raw[1:] if line.strip()]
    return count, names


def extraction_self_valid(extract_dir: Path) -> list[str] | None:
    """Validate an extraction against ITS OWN marker, without the source ZIP.

    Used to decide — *before* downloading the ~15 GB Bronze ZIP — whether a
    prior rerun already produced a complete, valid extraction. Returns the list
    of extracted CSV basenames (in marker order) when the extraction is
    self-consistent: the marker is present and parseable, its count matches the
    number of recorded names, and every recorded CSV exists and is non-empty.
    Returns ``None`` otherwise, in which case the caller must download the ZIP
    and extract (the ZIP remains the authoritative member list).

    This is intentionally weaker than :func:`extraction_is_valid` (which also
    cross-checks against the archive's actual members) because the whole point
    is to avoid touching the archive on a clean rerun. The marker is only
    written after a fully successful extraction, so trusting it here is safe;
    any mismatch with the real archive would have required the archive to change
    between runs, which also invalidates the shared v2_temp reuse assumption.
    """
    marker = read_extract_marker(extract_dir)
    if marker is None:
        return None
    count, names = marker
    if not names or count != len(names):
        return None
    for name in names:
        csv_path = extract_dir / name
        if not csv_path.exists() or csv_path.stat().st_size == 0:
            return None
    return names


def extraction_is_valid(extract_dir: Path, expected_members: list[str]) -> bool:
    """Return True when *extract_dir* holds a proven-complete extraction.

    Valid iff:
    - the marker is present and parseable,
    - its recorded count matches ``len(expected_members)``, and
    - every expected CSV basename exists in *extract_dir* and is non-empty.
    """
    marker = read_extract_marker(extract_dir)
    if marker is None:
        return False
    count, _names = marker
    expected_names = [Path(m).name for m in expected_members]
    if count != len(expected_names):
        return False
    for name in expected_names:
        csv_path = extract_dir / name
        if not csv_path.exists() or csv_path.stat().st_size == 0:
            return False
    return True


def make_run_dir(
    volume_root: Path,
    run_id: str | None = None,
) -> Path:
    """Create and return a run-specific subdirectory inside the volume.

    Parameters
    ----------
    volume_root:
        UC volume root path (from :func:`uc_volume_path`).
    run_id:
        Unique run identifier.  Defaults to a fresh UUID4.

    Returns
    -------
    Path
        The created run directory, e.g.
        ``/Volumes/workspace/default/v2_temp/runs/abc-123/``.
    """
    run_id = run_id or str(uuid.uuid4())
    run_dir = volume_root / "runs" / run_id
    (run_dir / "source").mkdir(parents=True, exist_ok=True)
    (run_dir / "extracted").mkdir(parents=True, exist_ok=True)
    log.info("run directory created: %s", run_dir)
    return run_dir


# ---------------------------------------------------------------------------
# Public factory function
# ---------------------------------------------------------------------------


def download_and_extract(
    bucket: str,
    bronze_key: str,
    *,
    volume_base_path: str | Path | None = None,
    tmp_dir: str | None = None,
    run_id: str | None = None,
    copy_fn: CopyFn | None = None,
    s3_client: S3Client | None = None,
    region: str | None = None,
) -> BronzeArchive:
    """Download a Bronze ZIP from S3 and extract its pNEUMA CSV member.

    Temporary files are placed inside the UC managed volume run directory::

        /Volumes/<catalog>/<schema>/<volume>/runs/<run_id>/
        ├── source/<archive>.zip
        └── extracted/pnemas.csv

    Copy mechanism
    --------------
    How the object is fetched from S3 is pluggable via ``copy_fn``:

    - **Default (boto3):** used for local development and the opt-in
      integration test, where boto3 credentials are available.
    - **Databricks serverless:** boto3 has no credentials on serverless
      compute.  Pass a ``copy_fn`` that uses ``dbutils.fs.cp`` (or Spark),
      which reads through the Unity Catalog external-location credential.
      See :func:`dbutils_copy_fn` for a ready-made adapter.

    Parameters
    ----------
    bucket:
        S3 bucket name.
    bronze_key:
        Full S3 object key of the Bronze ZIP
        (e.g. ``"bronze/pneuma/pNEUMA_dataset.zip"``).
    volume_base_path:
        Override the UC volume root path.  When ``None``, resolved from
        ``UC_CATALOG`` / ``UC_SCHEMA`` / ``UC_VOLUME`` environment variables
        or their defaults.
    tmp_dir:
        Legacy override for the working directory root (used by tests to
        avoid touching the UC volume path).  Takes priority over
        ``volume_base_path`` when supplied.
    run_id:
        Unique identifier for this pipeline run.  Used as a sub-directory
        name inside the volume to prevent collisions.  Defaults to UUID4.
    copy_fn:
        Callable ``(bucket, key, dest_path) -> None`` that copies the S3
        object to ``dest_path``.  When ``None``, a boto3 downloader is used.
    s3_client:
        Optional pre-built boto3 S3 client (used only by the default boto3
        copy path).  When omitted a new client is created using the standard
        credential chain.
    region:
        AWS region passed to the boto3 client when ``s3_client`` is not
        provided.  Ignored if ``s3_client`` or ``copy_fn`` is supplied.

    Returns
    -------
    BronzeArchive
        State object containing local paths.  Call ``.cleanup()`` after
        Silver validation succeeds.

    Raises
    ------
    BronzeReaderError
        If the object cannot be downloaded, the archive cannot be read, or no
        eligible CSV member is found.
    """
    # ── Resolve working directory ────────────────────────────────────────────
    legacy_layout = tmp_dir is not None
    if legacy_layout:
        # Legacy path: flat directory, no run_id sub-structure (tests).
        work_root = Path(tmp_dir)
        work_root.mkdir(parents=True, exist_ok=True)
        source_dir = work_root
        extract_target = work_root
        run_dir = work_root
    else:
        vol_root = Path(volume_base_path) if volume_base_path else uc_volume_path()
        # Per-run directory still holds the downloaded ZIP under source/, but
        # the extraction targets a STABLE archive-keyed directory shared across
        # reruns so a prior complete extraction can be reused.
        run_dir = make_run_dir(vol_root, run_id=run_id)
        source_dir = run_dir / "source"
        extract_target = extraction_dir(vol_root, bronze_key)

        # ── Early reuse: skip the ~15 GB ZIP DOWNLOAD too, not just extraction ─
        # If a prior rerun already produced a complete, self-consistent
        # extraction (validated against its own _EXTRACT_COMPLETE marker — no
        # archive needed), return it WITHOUT downloading the Bronze ZIP at all.
        # This is the common rerun case (v2_temp survives only when a prior run
        # did not fully succeed), so re-downloading 14.68 GB every retry is pure
        # waste. The nominal local_zip_path is recorded for the result object
        # but is never fetched; cleanup() guards on existence so its absence is
        # harmless.
        reused_names = extraction_self_valid(extract_target)
        if reused_names is not None:
            extracted_csv_paths = [extract_target / name for name in reused_names]
            log.info(
                "REUSED prior extraction WITHOUT ZIP download: %d members from %s",
                len(extracted_csv_paths),
                extract_target,
            )
            return BronzeArchive(
                bucket=bucket,
                bronze_key=bronze_key,
                run_dir=run_dir,
                local_zip_path=source_dir / _zip_filename_from_key(bronze_key),
                extracted_csv_paths=extracted_csv_paths,
                zip_members=list(reused_names),
                extract_dir=extract_target,
                reused_extraction=True,
            )

    # ── Resolve copy mechanism ───────────────────────────────────────────────
    if copy_fn is None:
        client = s3_client or boto3.client("s3", region_name=region)
        copy_fn = _boto3_copy_fn(client)

    # ── 1. Copy ZIP from S3 → source/ ───────────────────────────────────────
    zip_filename = _zip_filename_from_key(bronze_key)
    local_zip_path = source_dir / zip_filename

    log.info("copying s3://%s/%s → %s", bucket, bronze_key, local_zip_path)
    try:
        copy_fn(bucket, bronze_key, str(local_zip_path))
    except Exception as exc:
        raise BronzeReaderError(
            f"failed to copy s3://{bucket}/{bronze_key}: {exc}"
        ) from exc

    if not local_zip_path.exists():
        raise BronzeReaderError(
            f"copy_fn completed but no file at {local_zip_path} "
            f"(s3://{bucket}/{bronze_key})"
        )

    log.info(
        "copy complete: %s (%d bytes)",
        local_zip_path,
        local_zip_path.stat().st_size,
    )

    # ── 2. Inspect ZIP contents ──────────────────────────────────────────────
    try:
        with zipfile.ZipFile(local_zip_path, "r") as zf:
            all_members = zf.namelist()
    except zipfile.BadZipFile as exc:
        raise BronzeReaderError(
            f"not a valid ZIP archive: {local_zip_path}: {exc}"
        ) from exc

    log.info("ZIP contains %d member(s): %s", len(all_members), all_members)

    # ── 3. Select CSV members ────────────────────────────────────────────────
    # The pNEUMA archive contains one CSV per drone/session. EVERY CSV must be
    # extracted and reach Silver — selecting only the first silently discards
    # source files and collapses the dataset to a single source_file.
    csv_members = _select_csv_members(all_members)
    if not csv_members:
        raise BronzeReaderError(
            f"no .csv members found in {bronze_key}; members: {all_members}"
        )
    log.info(
        "extracting all %d CSV member(s) from %s: %s",
        len(csv_members),
        bronze_key,
        csv_members,
    )

    # Guard against two archive members flattening to the same basename, which
    # would clobber one file with another during extraction. Done up front so
    # the duplicate error is raised regardless of whether we reuse or extract.
    expected_members: list[str] = []
    seen_names: dict[str, str] = {}
    for member in csv_members:
        csv_filename = Path(member).name
        if csv_filename in seen_names:
            raise BronzeReaderError(
                f"duplicate CSV basename '{csv_filename}' in {bronze_key}: "
                f"members {seen_names[csv_filename]!r} and {member!r} collide"
            )
        seen_names[csv_filename] = member
        expected_members.append(csv_filename)

    # ── 4. Reuse a prior complete extraction, or extract fresh ───────────────
    reused_extraction = False
    if extract_target.exists() and extraction_is_valid(extract_target, expected_members):
        # A prior extraction is proven complete + valid — reuse it. Build the
        # path list ordered to match csv_members (== expected_members order).
        extracted_csv_paths = [extract_target / name for name in expected_members]
        reused_extraction = True
        log.info(
            "REUSED prior extraction: %d members from %s",
            len(extracted_csv_paths),
            extract_target,
        )
    else:
        # Stale/partial/absent — discard any existing extraction and extract
        # fresh. The rmtree only applies to the non-legacy, dedicated
        # archive-keyed directory; the legacy flat layout shares its directory
        # with the downloaded ZIP and must not be wiped.
        if not legacy_layout and extract_target.exists():
            shutil.rmtree(extract_target)
            log.info("stale/partial extraction discarded: %s", extract_target)
        extract_target.mkdir(parents=True, exist_ok=True)

        extracted_csv_paths = []
        for member in csv_members:
            target_path = extract_target / Path(member).name
            log.info("extracting %s → %s", member, target_path)
            try:
                with zipfile.ZipFile(local_zip_path, "r") as zf:
                    extracted_to = zf.extract(member, path=str(extract_target))
                    extracted_path = Path(extracted_to)
                    if extracted_path != target_path:
                        extracted_path.rename(target_path)
                        _remove_empty_parents(
                            extracted_path.parent, stop_at=extract_target
                        )
            except (zipfile.BadZipFile, KeyError, OSError) as exc:
                raise BronzeReaderError(
                    f"failed to extract {member} from {local_zip_path}: {exc}"
                ) from exc

            log.info(
                "extraction complete: %s (%d bytes)",
                target_path,
                target_path.stat().st_size,
            )
            extracted_csv_paths.append(target_path)

        # Marker is written ONLY after every member has been extracted, so its
        # presence (plus validity) proves completeness to a later rerun.
        write_extract_marker(extract_target, expected_members)
        log.info("EXTRACTED fresh: %d members", len(extracted_csv_paths))

    return BronzeArchive(
        bucket=bucket,
        bronze_key=bronze_key,
        run_dir=run_dir,
        local_zip_path=local_zip_path,
        extracted_csv_paths=extracted_csv_paths,
        zip_members=list(csv_members),
        # Legacy flat layout keeps extract_dir None so cleanup removes
        # everything exactly as before; the non-legacy shared extraction dir is
        # retained by cleanup and dropped only with the v2_temp volume.
        extract_dir=None if legacy_layout else extract_target,
        reused_extraction=reused_extraction,
    )


def list_bronze_zip_members(
    bucket: str,
    bronze_key: str,
    *,
    s3_client: S3Client | None = None,
    region: str | None = None,
) -> list[str]:
    """Return the member names inside a Bronze ZIP without extracting.

    Downloads the full object into memory for inspection.  Suitable for the
    test ZIP (a few MB); for the full production archive a range-request
    optimisation would be preferred.

    Parameters
    ----------
    bucket, bronze_key, s3_client, region:
        As for :func:`download_and_extract`.

    Returns
    -------
    list[str]
        ZIP member names in archive order.

    Raises
    ------
    BronzeReaderError
        If the download or ZIP inspection fails.
    """
    import io

    from botocore.exceptions import BotoCoreError, ClientError

    client = s3_client or boto3.client("s3", region_name=region)

    log.info("inspecting ZIP members for s3://%s/%s", bucket, bronze_key)
    try:
        response = client.get_object(Bucket=bucket, Key=bronze_key)
        body = response["Body"].read()
    except (BotoCoreError, ClientError) as exc:
        raise BronzeReaderError(
            f"failed to download s3://{bucket}/{bronze_key}: {exc}"
        ) from exc

    try:
        with zipfile.ZipFile(io.BytesIO(body), "r") as zf:
            members = zf.namelist()
    except zipfile.BadZipFile as exc:
        raise BronzeReaderError(
            f"not a valid ZIP archive at s3://{bucket}/{bronze_key}: {exc}"
        ) from exc

    log.info("found %d member(s): %s", len(members), members)
    return members


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _zip_filename_from_key(s3_key: str) -> str:
    """Return the filename portion of an S3 key."""
    return Path(s3_key).name or "archive.zip"


def _select_csv_members(members: list[str]) -> list[str]:
    """Return ZIP members whose name ends with ``.csv`` (case-insensitive).

    Filters out macOS ``__MACOSX`` artefacts and hidden files.
    """
    return [
        m for m in members
        if m.lower().endswith(".csv")
        and not m.startswith("__MACOSX")
        and not Path(m).name.startswith(".")
    ]


def _try_rmdir(directory: Path) -> None:
    """Remove *directory* if it exists and is empty.  Logs but does not raise."""
    try:
        if directory.exists():
            directory.rmdir()
            log.info("removed empty directory: %s", directory)
    except OSError as exc:
        log.warning("could not remove directory %s: %s", directory, exc)


def _remove_empty_parents(directory: Path, *, stop_at: Path) -> None:
    """Remove empty parent directories up to (but not including) *stop_at*."""
    current = directory
    while current != stop_at and current.exists():
        try:
            current.rmdir()
            log.debug("removed empty directory: %s", current)
            current = current.parent
        except OSError:
            break
