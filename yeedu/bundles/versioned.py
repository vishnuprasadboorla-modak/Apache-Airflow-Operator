from __future__ import annotations

import fcntl
import gzip
import hashlib
import json
import logging
import os
import shutil
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from airflow.dag_processing.bundles.base import BaseDagBundle

try:
    from airflow.dag_processing.bundles.base import BundleVersion
except ImportError:  # Airflow before 3.4 takes a plain string
    BundleVersion = None

log = logging.getLogger(__name__)

STORE_DIR = ".yeedu_versions"
# Files REST writes before an atomic rename, and other files that are not pipeline content
SKIP_SUFFIXES = (".tmp", ".pyc", ".swp")
# Keeps the store out of DAG parsing even after a switch back to Airflow's own bundle (works as glob and regexp)
IGNORE_FILE = ".airflowignore"
IGNORE_LINE = STORE_DIR


class YeeduVersionedDagBundle(BaseDagBundle):
    """The DAG folder with versions, so a pipeline run keeps the definition it started with.

    REST keeps writing files to ``path``. Each refresh snapshots the folder into ``.yeedu_versions``:
    ``blobs/`` (file contents by hash), ``manifests/<version>.json.gz`` (file -> hash and the snapshot time),
    ``views/<version>/`` (the folder as it was, hard links to blobs) and ``current`` (link to the latest view).
    The DAG processor parses ``current``; a task loads the view of its run's ``bundle_version``.
    """

    supports_versioning = True

    def __init__(self, *, path: str | None = None, view_ttl_hours: float = 6, manifest_ttl_days: float = 30,
                 cleanup_interval_minutes: float = 60, **kwargs) -> None:
        super().__init__(**kwargs)
        if path is None:
            from airflow import settings
            path = settings.DAGS_FOLDER
        self.live_dir = Path(path)
        self.store = self.live_dir / STORE_DIR
        self.view_ttl_seconds = float(view_ttl_hours) * 3600
        self.manifest_ttl_seconds = float(manifest_ttl_days) * 86400
        self.cleanup_interval_seconds = float(cleanup_interval_minutes) * 60
        self._hash_cache: dict[str, tuple[int, int, str]] | None = None

    # ---- Airflow bundle interface ----

    @property
    def path(self) -> Path:
        if self.version:
            return self.store / "views" / self.version
        return self.store / "current"

    def get_current_version(self):
        version = self.version or self._current_version()
        if version is None or BundleVersion is None:
            return version
        return BundleVersion(version=version)

    def initialize(self) -> None:
        if self.version:
            self._ensure_view(self.version)
            if self.version:
                self._mark_used(self.version)
        else:
            with self._store_lock():
                self._ensure_airflowignore()
                if self._current_version() is None:
                    self.snapshot()
        super().initialize()

    def refresh(self) -> None:
        if self.version:
            # A pinned version never changes
            return
        with self._store_lock():
            self.snapshot()
            self._cleanup_if_due()

    # ---- snapshot ----

    def snapshot(self) -> str:
        """Snapshot the live folder and return its version id (unchanged content keeps the same id)."""
        started = time.time()
        snapshot_at = datetime.now(timezone.utc).isoformat()
        cache = self._load_hash_cache()
        cache_changed = False
        files: dict[str, str] = {}
        for rel, full in self._live_files():
            try:
                st = full.stat()
                cached = cache.get(rel)
                if cached and cached[0] == st.st_mtime_ns and cached[1] == st.st_size and self._blob(cached[2]).exists():
                    files[rel] = cached[2]
                    continue
                data = full.read_bytes()
            except FileNotFoundError:
                # Removed while the folder was read: it is not in this version
                continue
            sha = hashlib.sha256(data).hexdigest()
            self._write_blob(sha, data)
            files[rel] = sha
            cache[rel] = (st.st_mtime_ns, st.st_size, sha)
            cache_changed = True
        for rel in set(cache) - set(files):
            cache.pop(rel, None)
            cache_changed = True
        if cache_changed:
            self._save_hash_cache(cache)

        version = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()[:16]
        if version == self._current_version():
            return version
        if not self._manifest_path(version).exists():
            self._write_manifest(version, {"version": version, "snapshot_at": snapshot_at, "files": files})
        self._ensure_view(version, files)
        self._point_current(version)
        log.info("Pipeline folder version %s: %s files, %.0f ms", version, len(files), (time.time() - started) * 1000)
        return version

    def _ensure_airflowignore(self) -> None:
        ignore_file = self.live_dir / IGNORE_FILE
        try:
            lines = ignore_file.read_text().splitlines()
        except FileNotFoundError:
            lines = []
        # Lines already written by hand (".yeedu_versions/") count as present
        if any(line.split("#")[0].strip().rstrip("/") == IGNORE_LINE for line in lines):
            return
        lines.append(IGNORE_LINE)
        tmp = self.live_dir / f"{IGNORE_FILE}.{os.getpid()}.tmp"
        try:
            self.live_dir.mkdir(parents=True, exist_ok=True)
            tmp.write_text("\n".join(lines) + "\n")
            os.replace(tmp, ignore_file)
        except OSError as error:
            log.warning("Could not add %s to %s: %s", IGNORE_LINE, ignore_file, error)

    def _live_files(self):
        for root, dirs, names in os.walk(self.live_dir):
            # Our own store, caches and hidden folders are not pipeline content
            dirs[:] = [d for d in dirs if not d.startswith(".") and d != "__pycache__"]
            for name in names:
                if name.endswith(SKIP_SUFFIXES) or ".tmp" in name:
                    continue
                full = Path(root, name)
                if full.is_file():
                    yield full.relative_to(self.live_dir).as_posix(), full

    # ---- views ----

    def _ensure_view(self, version: str, files: dict[str, str] | None = None) -> None:
        view = self.store / "views" / version
        if view.exists():
            return
        if files is None:
            manifest = self.read_manifest(version)
            if manifest is None:
                log.warning("Pipeline folder version %s is no longer kept, the latest version is used", version)
                self.version = None
                return
            files = manifest["files"]
        tmp = self.store / "views" / f".tmp-{version}-{os.getpid()}-{time.time_ns()}"
        tmp.mkdir(parents=True)
        for rel, sha in files.items():
            dst = tmp / rel
            dst.parent.mkdir(parents=True, exist_ok=True)
            try:
                os.link(self._blob(sha), dst)
            except OSError:
                shutil.copyfile(self._blob(sha), dst)
        try:
            os.rename(tmp, view)
        except OSError:
            # Another process built the same view first
            shutil.rmtree(tmp, ignore_errors=True)

    def _point_current(self, version: str) -> None:
        link = self.store / f".current-{os.getpid()}"
        if link.is_symlink() or link.exists():
            link.unlink()
        os.symlink(Path("views") / version, link)
        os.replace(link, self.store / "current")

    def _current_version(self) -> str | None:
        try:
            return Path(os.readlink(self.store / "current")).name
        except OSError:
            return None

    def _mark_used(self, version: str) -> None:
        used = self.store / "used" / version
        try:
            used.parent.mkdir(parents=True, exist_ok=True)
            used.touch()
        except OSError:
            pass

    # ---- blobs and manifests ----

    def _blob(self, sha: str) -> Path:
        return self.store / "blobs" / sha[:2] / sha

    def _write_blob(self, sha: str, data: bytes) -> None:
        blob = self._blob(sha)
        if blob.exists():
            return
        blob.parent.mkdir(parents=True, exist_ok=True)
        tmp = blob.with_name(f".{sha}.{os.getpid()}.tmp")
        tmp.write_bytes(data)
        os.replace(tmp, blob)

    def _manifest_path(self, version: str) -> Path:
        return self.store / "manifests" / f"{version}.json.gz"

    def _write_manifest(self, version: str, manifest: dict) -> None:
        path = self._manifest_path(version)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{version}.{os.getpid()}.tmp")
        with gzip.open(tmp, "wt", encoding="utf-8") as f:
            json.dump(manifest, f, sort_keys=True)
        os.replace(tmp, path)

    def read_manifest(self, version: str) -> dict | None:
        try:
            with gzip.open(self._manifest_path(version), "rt", encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return None

    def _load_hash_cache(self) -> dict:
        if self._hash_cache is None:
            try:
                raw = json.loads((self.store / "hash_cache.json").read_text())
                self._hash_cache = {k: tuple(v) for k, v in raw.items()}
            except (OSError, ValueError):
                self._hash_cache = {}
        return self._hash_cache

    def _save_hash_cache(self, cache: dict) -> None:
        self.store.mkdir(parents=True, exist_ok=True)
        tmp = self.store / f".hash_cache.{os.getpid()}.tmp"
        tmp.write_text(json.dumps(cache))
        os.replace(tmp, self.store / "hash_cache.json")

    # ---- cleanup ----

    def _cleanup_if_due(self) -> None:
        marker = self.store / "last_cleanup"
        try:
            if time.time() - marker.stat().st_mtime < self.cleanup_interval_seconds:
                return
        except FileNotFoundError:
            pass
        marker.touch()
        try:
            self.cleanup()
        except Exception:
            log.exception("Cleanup of old pipeline folder versions failed")

    def cleanup(self) -> None:
        """Remove views unused for a while (rebuilt on demand), old manifests and blobs no manifest uses."""
        now = time.time()
        current = self._current_version()
        views = self.store / "views"
        for view in views.iterdir() if views.exists() else []:
            if view.name == current:
                continue
            used = self.store / "used" / view.name
            last = max(view.stat().st_mtime, used.stat().st_mtime if used.exists() else 0)
            if now - last > self.view_ttl_seconds or (view.name.startswith(".tmp-") and now - last > 3600):
                shutil.rmtree(view, ignore_errors=True)
        keep: set[str] = set()
        manifests = self.store / "manifests"
        for path in manifests.glob("*.json.gz") if manifests.exists() else []:
            version = path.name[: -len(".json.gz")]
            if version != current and now - path.stat().st_mtime > self.manifest_ttl_seconds:
                path.unlink(missing_ok=True)
                (self.store / "used" / version).unlink(missing_ok=True)
                continue
            manifest = self.read_manifest(version)
            if manifest:
                keep.update(manifest["files"].values())
        blobs = self.store / "blobs"
        for blob in blobs.glob("*/*") if blobs.exists() else []:
            if blob.name not in keep and now - blob.stat().st_mtime > 3600:
                blob.unlink(missing_ok=True)

    @contextmanager
    def _store_lock(self):
        # Shared by every container on the volume (Airflow's own lock is per container)
        self.store.mkdir(parents=True, exist_ok=True)
        with open(self.store / ".lock", "w") as lock_file:
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(lock_file, fcntl.LOCK_UN)
