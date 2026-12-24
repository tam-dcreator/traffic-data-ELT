"""Reusable Databricks runtime bootstrap operations.

Packaged, importable building blocks for provisioning the Databricks runtime
infrastructure as V2 pipeline run needs, so an Airflow DAG can orchestrate them
without embedding build/upload/volume logic in DAG source and without shelling
out to the CLI scripts directly:

    * :func:`ensure_artifact_volume` — persistent UC volume for versioned wheels
    * :func:`ensure_versioned_wheel`  — build+upload the exact version+SHA wheel,
      reuse if it already exists (never rebuild/overwrite an existing artifact)
    * :func:`ensure_temp_volume`      — the temporary ``v2_temp`` working volume

Design
------
All external commands (``databricks``, ``pip``, ``git``) go through a small
:class:`CommandRunner` seam so the operations are unit-testable with an injected
fake runner — no live Databricks, network, or build required.  The default
runner shells out with ``DATABRICKS_HOST`` stripped from the child environment
(sourcing ``.env`` may set a placeholder host that would otherwise override the
chosen CLI profile).

Nothing here reads or logs secrets: only non-secret identifiers (catalog,
schema, volume, wheel name, git SHA, artifact path) are handled.

Wheel identity
--------------
The deployed artifact is versioned by project version **and** git SHA, with the
SHA carried in the PEP 427 build-tag slot (prefixed with ``0_`` so it starts
with a digit, as the spec requires)::

    traffic_data_elt-<version>-0_<git_sha>-py3-none-any.whl

so a given commit maps to exactly one immutable artifact.  ``pip wheel`` always
produces the un-suffixed ``traffic_data_elt-<version>-py3-none-any.whl``; the
SHA-stamped name is applied on upload.  If the SHA-stamped artifact already
exists in the artifact volume the build+upload is skipped (idempotent reuse).
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from traffic_data_elt.utils import get_logger

log = get_logger(__name__)

# Package distribution name as it appears in the built wheel filename.
_DIST_NAME = "traffic_data_elt"

# PEP 427 build tags must start with a digit. The git SHA (which may start with
# a letter, e.g. "ca10ffb") is placed in the build-tag slot with this numeric
# prefix so the wheel filename stays valid for pip.
_BUILD_TAG_PREFIX = "0_"

# Volume that must never be treated as a temporary/working volume.
_ARTIFACT_VOLUME_DEFAULT = "v2_artifacts"


# ---------------------------------------------------------------------------
# Command runner seam (injectable for tests)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class CommandResult:
    """Result of an external command invocation."""

    returncode: int
    stdout: str = ""
    stderr: str = ""

    @property
    def ok(self) -> bool:
        return self.returncode == 0


# A runner takes an argv list and returns a CommandResult.
CommandRunner = Callable[[list[str]], CommandResult]


def default_command_runner(
    cmd: list[str], *, timeout: int = 900, stdin: str | None = None
) -> CommandResult:
    """Run *cmd* as a subprocess with ``DATABRICKS_HOST`` stripped.

    Captures stdout/stderr as text.  Never raises on non-zero exit — the caller
    inspects :pyattr:`CommandResult.returncode`.

    Parameters
    ----------
    stdin:
        Optional string fed to the child process on standard input. This is how
        secrets are passed to the Databricks CLI (``secrets put-secret``) so the
        secret value never appears in argv or logs.
    """
    env = dict(os.environ)
    env.pop("DATABRICKS_HOST", None)
    try:
        # Trusted, code-constructed argv (databricks/pip/git) — never user input;
        # returncode is inspected by callers rather than raising via check=True.
        p = subprocess.run(  # noqa: S603, PLW1510
            cmd, capture_output=True, text=True, env=env, timeout=timeout,
            input=stdin,
        )
        return CommandResult(p.returncode, p.stdout, p.stderr)
    except (subprocess.SubprocessError, OSError) as exc:  # pragma: no cover - env dependent
        return CommandResult(1, "", str(exc))


def databricks_argv(profile: str, *args: str) -> list[str]:
    """Build a ``databricks`` argv, honouring the implicit-DEFAULT convention.

    The implicit ``[DEFAULT]`` profile is selected by OMITTING ``--profile``;
    passing ``--profile DEFAULT`` fails to resolve on the Databricks CLI.

    This is the single shared argv builder used by both the bootstrap helpers
    and the Neon-secret bootstrap script so the profile convention lives in one
    place.
    """
    prefix = [] if profile.upper() in ("", "DEFAULT") else ["--profile", profile]
    return ["databricks", *prefix, *args]


# Backwards-compatible private alias (kept so existing internal call sites and
# tests that reference the old name continue to work).
_databricks_argv = databricks_argv


# ---------------------------------------------------------------------------
# Pure helpers (no external commands)
# ---------------------------------------------------------------------------


def parse_volume_path(volume_path: str) -> tuple[str, str, str]:
    """Return ``(catalog, schema, volume)`` from a UC volume path.

    Accepts either a ``/Volumes/<cat>/<sch>/<vol>[/...]`` path or a bare
    ``<cat>.<sch>.<vol>`` fully-qualified name.

    Raises
    ------
    ValueError
        If the path does not contain catalog/schema/volume components.
    """
    p = volume_path.strip()
    p = p.removeprefix("dbfs:")
    parts = p.strip("/").split("/")
    if parts and parts[0] == "Volumes":
        parts = parts[1:]
    if len(parts) >= 3 and "." not in parts[0]:
        return parts[0], parts[1], parts[2]
    # Bare fully-qualified name "cat.sch.vol".
    dotted = p.strip("/").split(".")
    if len(dotted) == 3 and all(dotted):
        return dotted[0], dotted[1], dotted[2]
    raise ValueError(
        f"cannot parse catalog/schema/volume from {volume_path!r}; expected "
        f"/Volumes/<cat>/<sch>/<vol> or <cat>.<sch>.<vol>"
    )


def versioned_wheel_name(version: str, git_sha: str) -> str:
    """Return the SHA-stamped wheel filename for *version* + *git_sha*.

    The git SHA is carried in the PEP 427 **build-tag** slot of the wheel
    filename::

        {distribution}-{version}-{build tag}-{python}-{abi}-{platform}.whl

    PEP 427 requires the build tag to **start with a digit**, so the SHA is
    prefixed with ``0_`` (e.g. ``0_abc1234``). A bare SHA such as ``abc1234``
    would produce ``...-0.1.0-abc1234-py3-none-any.whl``, which pip rejects with
    "is not a valid wheel filename" because ``abc1234`` is neither a valid build
    tag (must start with a digit) nor part of the version.

    The build tag does not change the installed version — the wheel still
    installs as *version* — but it keeps one commit → one immutable artifact.

    Example: ``versioned_wheel_name("0.1.0", "abc1234")`` →
    ``"traffic_data_elt-0.1.0-0_abc1234-py3-none-any.whl"``.
    """
    if not version:
        raise ValueError("version is required")
    sha = git_sha or "nogit"
    return f"{_DIST_NAME}-{version}-{_BUILD_TAG_PREFIX}{sha}-py3-none-any.whl"


# ---------------------------------------------------------------------------
# Bootstrap operations
# ---------------------------------------------------------------------------


def resolve_git_sha(
    repo_root: str | Path, *, runner: CommandRunner = default_command_runner
) -> str:
    """Return the short git SHA of *repo_root*, or ``"nogit"`` if unavailable."""
    res = runner(["git", "-C", str(repo_root), "rev-parse", "--short", "HEAD"])
    return res.stdout.strip() if res.ok and res.stdout.strip() else "nogit"


# ---------------------------------------------------------------------------
# Wheel identity (commit SHA when clean; SHA + content fingerprint when dirty)
# ---------------------------------------------------------------------------
#
# The deployed wheel is named from a single "identity" string placed in the
# PEP 427 build-tag slot. Using the bare git SHA is correct ONLY when the
# working tree is clean (one commit → one immutable artifact, reused across
# runs). On a development branch with UNCOMMITTED changes, the SHA alone is a
# trap: a wheel previously built and uploaded from the committed code at that
# SHA already exists, so ``ensure_versioned_wheel`` would REUSE it and the
# notebook would ``pip install`` STALE packaged code, silently ignoring the
# working-tree edits.
#
# ``resolve_wheel_identity`` fixes that. When the working tree is dirty it
# appends a short fingerprint of the EXACT build inputs (``pyproject.toml`` +
# ``src/**``) — the files ``pip wheel`` actually packages — so a wheel built
# from changed source gets a DIFFERENT filename than the committed-SHA wheel
# and can never be reused in its place. The fingerprint is sensitive to tracked
# edits AND to untracked new source modules (e.g. a freshly added
# ``uc_volumes.py``), so any source divergence forces a rebuild.

# Length of the content-fingerprint suffix appended to the SHA on a dirty tree.
# Kept short — it only has to differ when the source differs, not be
# cryptographically unique.
_CONTENT_FP_LEN = 10


def resolve_wheel_identity(
    repo_root: str | Path, *, runner: CommandRunner = default_command_runner
) -> str:
    """Return the build-tag identity for the versioned wheel name.

    Clean working tree → the git short SHA (stable; reused across runs so a
    clean commit maps to one immutable artifact). Dirty working tree →
    ``"<sha>d<content_fp>"`` where the content fingerprint hashes
    ``pyproject.toml`` + ``src/**``, so changed (uncommitted) source — including
    untracked new modules — produces a different filename and is never mistaken
    for the committed-SHA wheel. ``versioned_wheel_name`` prefixes this with
    ``0_`` so the PEP 427 build tag still starts with a digit.
    """
    short_sha = resolve_git_sha(repo_root, runner=runner)
    if _working_tree_dirty(repo_root, runner=runner):
        fp = _source_content_fingerprint(repo_root)
        return f"{short_sha}d{fp[:_CONTENT_FP_LEN]}"
    return short_sha


def _working_tree_dirty(
    repo_root: str | Path, *, runner: CommandRunner = default_command_runner
) -> bool:
    """True when *repo_root* has uncommitted/untracked changes.

    Uses ``git status --porcelain --no-optional-locks`` (``--no-optional-locks``
    avoids writing the index, so this works on a READ-ONLY bind mount). If git
    is unavailable or errors (e.g. no ``.git``, read-only index), the tree is
    treated as dirty — the conservative choice that forces a rebuild and a
    content-derived identity rather than risking reuse of a stale SHA-named
    wheel.
    """
    res = runner([
        "git", "-C", str(repo_root), "status", "--porcelain",
        "--no-optional-locks",
    ])
    return (not res.ok) or bool(res.stdout.strip())


def _source_content_fingerprint(repo_root: str | Path) -> str:
    """SHA-256 hex digest of the wheel's actual build inputs.

    Hashes ``pyproject.toml`` and every file under ``src/`` (deterministic
    sorted order; excludes ``__pycache__``/``*.pyc``/``*.egg-info``). This is
    exactly what ``pip wheel`` packages, so a changed source file — tracked or
    untracked — changes the fingerprint and thus the wheel identity.
    """
    import hashlib

    root = Path(repo_root)
    h = hashlib.sha256()

    pyproject = root / "pyproject.toml"
    if pyproject.is_file():
        h.update(b"pyproject.toml:")
        h.update(pyproject.read_bytes())

    src = root / "src"
    if src.is_dir():
        for f in sorted(src.rglob("*")):
            if not f.is_file():
                continue
            if "__pycache__" in f.parts or f.suffix == ".pyc":
                continue
            if any(part.endswith(".egg-info") for part in f.parts):
                continue
            h.update(b"|")
            h.update(str(f.relative_to(root)).encode("utf-8"))
            h.update(b":")
            h.update(f.read_bytes())

    return h.hexdigest()


def _volume_exists(profile: str, catalog: str, schema: str, volume: str,
                   runner: CommandRunner) -> bool:
    res = runner(_databricks_argv(profile, "volumes", "read",
                                  f"{catalog}.{schema}.{volume}"))
    return res.ok


def ensure_artifact_volume(
    profile: str,
    artifact_path: str,
    *,
    runner: CommandRunner = default_command_runner,
) -> str:
    """Ensure the persistent UC artifact volume for *artifact_path* exists.

    Idempotent: reuses the volume if present, otherwise creates it as
    ``MANAGED``.  The artifact volume holds persistent versioned wheels and is
    NEVER dropped by pipeline cleanup.

    Returns
    -------
    str
        The fully-qualified volume name ``<catalog>.<schema>.<volume>``.

    Raises
    ------
    RuntimeError
        If the volume is absent and cannot be created.
    """
    catalog, schema, volume = parse_volume_path(artifact_path)
    fqn = f"{catalog}.{schema}.{volume}"
    if _volume_exists(profile, catalog, schema, volume, runner):
        log.info("artifact volume exists: %s (reused)", fqn)
        return fqn
    created = runner(_databricks_argv(profile, "volumes", "create",
                                      catalog, schema, volume, "MANAGED"))
    if not created.ok:
        raise RuntimeError(
            f"could not create artifact volume {fqn}: {created.stderr.strip()}"
        )
    log.info("artifact volume created: %s (MANAGED)", fqn)
    return fqn


def ensure_temp_volume(
    profile: str,
    temp_volume: str,
    *,
    runner: CommandRunner = default_command_runner,
) -> str:
    """Ensure the temporary working volume (``v2_temp``) exists.

    Idempotent: reuses if present, else creates ``MANAGED``.  A prior successful
    run may have dropped ``v2_temp``, so every new run must be able to recreate
    it automatically — this is that recreate step.

    *temp_volume* may be ``/Volumes/<cat>/<sch>/<vol>`` or ``<cat>.<sch>.<vol>``.

    Refuses to create the artifact volume by name (guards a misconfiguration
    that would confuse persistent and temporary storage).
    """
    catalog, schema, volume = parse_volume_path(temp_volume)
    if volume == _ARTIFACT_VOLUME_DEFAULT:
        raise ValueError(
            f"refusing to treat artifact volume {volume!r} as a temp volume"
        )
    fqn = f"{catalog}.{schema}.{volume}"
    if _volume_exists(profile, catalog, schema, volume, runner):
        log.info("temp volume exists: %s (reused)", fqn)
        return fqn
    created = runner(_databricks_argv(profile, "volumes", "create",
                                      catalog, schema, volume, "MANAGED"))
    if not created.ok:
        raise RuntimeError(
            f"could not create temp volume {fqn}: {created.stderr.strip()}"
        )
    log.info("temp volume created: %s (MANAGED)", fqn)
    return fqn


def wheel_exists(
    profile: str,
    artifact_dir: str,
    wheel_name: str,
    *,
    runner: CommandRunner = default_command_runner,
) -> bool:
    """True if *wheel_name* is already present in *artifact_dir* on Databricks."""
    dest_dir = artifact_dir.rstrip("/")
    res = runner(_databricks_argv(profile, "fs", "ls", f"dbfs:{dest_dir}"))
    return res.ok and wheel_name in res.stdout


@dataclass(frozen=True)
class WheelDeployResult:
    """Outcome of :func:`ensure_versioned_wheel`."""

    wheel_name: str
    wheel_path: str       # artifact-dir path (no dbfs: prefix), for WHEEL_PATH
    version: str
    git_sha: str
    reused: bool             # True when the exact wheel already existed


def _is_writable_dir(path: Path) -> bool:
    """True if *path* is a directory the current process can write into.

    Used to decide whether the wheel can be built in place or the source must
    be staged to a writable location first (read-only repo bind mount).
    """
    return os.access(str(path), os.W_OK | os.X_OK)


def _stage_build_source(repo_root: Path, dest: Path) -> None:
    """Copy the minimal wheel-build inputs from *repo_root* into *dest*.

    Copies ``pyproject.toml``, ``src/``, and any top-level ``README*``/
    ``LICENSE*`` (referenced by packaging metadata). Excludes build/VCS/cache
    artifacts so a stale in-tree ``*.egg-info`` from the read-only source is not
    carried over. *dest* is recreated fresh on each call.
    """
    import shutil

    if dest.exists():
        shutil.rmtree(dest)
    dest.mkdir(parents=True, exist_ok=True)

    pyproject = repo_root / "pyproject.toml"
    if not pyproject.is_file():
        raise RuntimeError(f"cannot stage build source: {pyproject} not found")
    shutil.copy2(pyproject, dest / "pyproject.toml")

    src = repo_root / "src"
    if not src.is_dir():
        raise RuntimeError(f"cannot stage build source: {src} not found")
    shutil.copytree(
        src, dest / "src",
        ignore=shutil.ignore_patterns(
            "*.egg-info", "__pycache__", "*.pyc", ".mypy_cache", ".pytest_cache"
        ),
    )

    # Optional metadata files that packaging config may reference.
    for pattern in ("README*", "LICENSE*"):
        for f in repo_root.glob(pattern):
            if f.is_file():
                shutil.copy2(f, dest / f.name)


def build_wheel(
    repo_root: str | Path,
    *,
    output_dir: str | Path | None = None,
    runner: CommandRunner = default_command_runner,
) -> Path:
    """Build the project wheel and return the newest wheel path.

    The source project is *repo_root* (passed explicitly to ``pip wheel`` rather
    than relying on the process working directory). The wheel is written to
    *output_dir* when given, otherwise to ``repo_root / "dist"``.

    Passing an explicit *output_dir* lets callers build from a READ-ONLY
    *repo_root* (e.g. a read-only repository bind mount in a container) while
    writing the artifact to a writable location.

    Raises ``RuntimeError`` on build failure or if no wheel is produced.
    """
    repo_root = Path(repo_root)
    dist = Path(output_dir) if output_dir is not None else repo_root / "dist"
    dist.mkdir(parents=True, exist_ok=True)

    # setuptools writes an in-tree ``src/*.egg-info`` during the build, which
    # fails when *repo_root* is a READ-ONLY mount (as in the Airflow container).
    # When the source tree is not writable, stage the minimal build inputs
    # (pyproject.toml + src/ + any README/LICENSE) into a writable directory and
    # build from there. A writable *repo_root* builds in place, unchanged.
    build_src = repo_root
    if not _is_writable_dir(repo_root):
        build_src = dist / "_src"
        _stage_build_source(repo_root, build_src)

    res = runner(
        ["python", "-m", "pip", "wheel", str(build_src), "-w", str(dist), "--no-deps"]
    )
    if not res.ok:
        raise RuntimeError(
            f"wheel build failed: {res.stderr.strip() or res.stdout.strip()}"
        )
    wheels = sorted(dist.glob(f"{_DIST_NAME}-*.whl"), key=lambda w: w.stat().st_mtime)
    if not wheels:
        raise RuntimeError("no wheel produced in dist/")
    return wheels[-1]


def validate_wheel_contents(wheel_file: str | Path) -> list[str]:
    """Return the required package modules missing from *wheel_file*.

    Confirms the wheel carries ``traffic_data_elt`` and the
    ``traffic_data_elt/databricks`` runtime package, and that it does NOT bundle
    ``.env`` or the dbt ``target/`` directory.  Returns a list of problems; an
    empty list means the wheel is valid.
    """
    import zipfile

    problems: list[str] = []
    with zipfile.ZipFile(wheel_file, "r") as zf:
        names = zf.namelist()
    has_pkg = any(n.startswith("traffic_data_elt/") for n in names)
    has_db = any(n.startswith("traffic_data_elt/databricks/") for n in names)
    if not has_pkg:
        problems.append("missing traffic_data_elt package")
    if not has_db:
        problems.append("missing traffic_data_elt.databricks runtime package")
    # Must not leak env or build artifacts.
    for bad in (".env", "dbt/traffic_dwh/target/"):
        if any(bad in n for n in names):
            problems.append(f"wheel unexpectedly contains {bad!r}")
    return problems


def ensure_versioned_wheel(
    profile: str,
    artifact_dir: str,
    *,
    repo_root: str | Path,
    version: str,
    git_sha: str | None = None,
    build_output_dir: str | Path | None = None,
    runner: CommandRunner = default_command_runner,
) -> WheelDeployResult:
    """Ensure the exact version+SHA wheel exists in *artifact_dir*.

    Reuse-if-exists: if the SHA-stamped wheel is already present, do nothing
    (no rebuild, no overwrite).  Otherwise build the wheel, validate its
    contents, upload it under the SHA-stamped name, and verify the upload.

    When the build is required and *repo_root* is not writable (e.g. a
    read-only repository bind mount), pass *build_output_dir* pointing at a
    writable location so the wheel can be produced without writing into
    *repo_root*.

    Returns a :class:`WheelDeployResult` (its ``wheel_path`` is the value to
    pass to jobs as ``WHEEL_PATH``).
    """
    # The wheel identity is the bare git SHA when clean, or SHA + content
    # fingerprint when the working tree is dirty — so a wheel built from
    # changed source can never reuse an older SHA-named artifact. Callers may
    # pass an explicit ``git_sha`` to force a specific identity (used by tests).
    sha = git_sha if git_sha is not None else resolve_wheel_identity(repo_root, runner=runner)
    wheel_name = versioned_wheel_name(version, sha)
    dest_dir = artifact_dir.rstrip("/")
    wheel_path = f"{dest_dir}/{wheel_name}"

    if wheel_exists(profile, dest_dir, wheel_name, runner=runner):
        log.info("versioned wheel exists: %s (reused, no rebuild)", wheel_name)
        return WheelDeployResult(wheel_name, wheel_path, version, sha, reused=True)

    # Build (produces the un-suffixed name) then upload under the SHA name.
    built = build_wheel(repo_root, output_dir=build_output_dir, runner=runner)
    problems = validate_wheel_contents(built)
    if problems:
        raise RuntimeError(f"wheel content validation failed: {problems}")

    # Ensure the artifact sub-directory exists (idempotent).
    runner(_databricks_argv(profile, "fs", "mkdirs", f"dbfs:{dest_dir}"))
    dest = f"dbfs:{wheel_path}"
    up = runner(_databricks_argv(profile, "fs", "cp", str(built), dest, "--overwrite"))
    if not up.ok:
        raise RuntimeError(f"wheel upload failed: {up.stderr.strip()}")

    if not wheel_exists(profile, dest_dir, wheel_name, runner=runner):
        raise RuntimeError("wheel not present after upload (verification failed)")

    log.info("versioned wheel deployed: %s", wheel_name)
    return WheelDeployResult(wheel_name, wheel_path, version, sha, reused=False)


# ---------------------------------------------------------------------------
# Databricks notebook deployment
# ---------------------------------------------------------------------------

# The notebooks the production pipeline submits, mapped to their workspace name.
# Each source file under the notebooks dir imports to <workspace_dir>/<stem>.
DEFAULT_NOTEBOOKS = ("silver_pipeline", "gold_pipeline", "serving_pipeline")

# Databricks prepends this magic header when a Python file is stored as a
# notebook. It is normalised away when comparing deployed vs local content.
_DATABRICKS_NB_HEADER = "# Databricks notebook source"


@dataclass(frozen=True)
class NotebookDeployResult:
    """Per-notebook deployment outcome."""

    name: str
    workspace_path: str
    action: str  # "imported" | "updated" | "unchanged"


def _normalise_notebook_source(text: str) -> str:
    """Return notebook body without the Databricks magic header / trailing WS.

    Databricks' SOURCE export prepends ``# Databricks notebook source`` and may
    normalise trailing whitespace; stripping the header + trailing blank lines
    lets a local file and its deployed export compare equal when unchanged.
    """
    lines = text.replace("\r\n", "\n").split("\n")
    if lines and lines[0].strip() == _DATABRICKS_NB_HEADER:
        lines = lines[1:]
    # Drop leading/trailing blank lines for a stable comparison.
    return "\n".join(lines).strip()


def _workspace_object_exists(profile: str, workspace_path: str,
                             runner: CommandRunner) -> bool:
    res = runner(_databricks_argv(profile, "workspace", "get-status", workspace_path))
    return res.ok


def _deployed_notebook_source(profile: str, workspace_path: str,
                              runner: CommandRunner) -> str | None:
    """Return the deployed notebook's SOURCE export, or None if absent/unreadable."""
    res = runner(_databricks_argv(
        profile, "workspace", "export", workspace_path, "--format", "SOURCE"
    ))
    if not res.ok:
        return None
    return res.stdout


def ensure_databricks_notebooks(
    profile: str,
    notebooks_dir: str | Path,
    *,
    workspace_dir: str = "/traffic_data",
    notebooks: tuple[str, ...] = DEFAULT_NOTEBOOKS,
    runner: CommandRunner = default_command_runner,
) -> list[NotebookDeployResult]:
    """Idempotently deploy the pipeline notebooks into the Databricks workspace.

    For each notebook the operation:

    1. ensures the *workspace_dir* (e.g. ``/traffic_data``) exists,
    2. imports the notebook if it is missing,
    3. overwrites it if the repository version differs from the deployed one
       (compared on normalised SOURCE content, ignoring the Databricks header),
    4. leaves it untouched if identical, and
    5. verifies each notebook exists after deployment.

    Does not assume the workspace directory was created manually.  Uses the
    selected Databricks CLI *profile*; never embeds credentials.

    Returns one :class:`NotebookDeployResult` per notebook.

    Raises
    ------
    FileNotFoundError
        If a source notebook file is missing under *notebooks_dir*.
    RuntimeError
        If the directory cannot be created, an import fails, or a notebook is
        absent after deployment (verification failure).
    """
    notebooks_dir = Path(notebooks_dir)
    wsdir = workspace_dir.rstrip("/") or "/traffic_data"

    # 1. Ensure the workspace directory exists (idempotent).
    mk = runner(_databricks_argv(profile, "workspace", "mkdirs", wsdir))
    if not mk.ok:
        raise RuntimeError(f"could not create workspace dir {wsdir}: {mk.stderr.strip()}")

    results: list[NotebookDeployResult] = []
    for name in notebooks:
        local_file = notebooks_dir / f"{name}.py"
        if not local_file.is_file():
            raise FileNotFoundError(f"notebook source not found: {local_file}")
        ws_path = f"{wsdir}/{name}"
        local_src = _normalise_notebook_source(local_file.read_text())

        exists = _workspace_object_exists(profile, ws_path, runner)
        action = "imported"
        if exists:
            deployed = _deployed_notebook_source(profile, ws_path, runner)
            if deployed is not None and _normalise_notebook_source(deployed) == local_src:
                log.info("notebook unchanged: %s", ws_path)
                # Still verify existence below.
                results.append(NotebookDeployResult(name, ws_path, "unchanged"))
                continue
            action = "updated"

        imp = runner(_databricks_argv(
            profile, "workspace", "import", ws_path,
            "--file", str(local_file), "--language", "PYTHON",
            "--format", "SOURCE", "--overwrite",
        ))
        if not imp.ok:
            raise RuntimeError(f"notebook import failed for {ws_path}: {imp.stderr.strip()}")

        # 5. Verify the notebook exists after deployment.
        if not _workspace_object_exists(profile, ws_path, runner):
            raise RuntimeError(f"notebook not present after import: {ws_path}")

        log.info("notebook %s: %s", action, ws_path)
        results.append(NotebookDeployResult(name, ws_path, action))

    return results
