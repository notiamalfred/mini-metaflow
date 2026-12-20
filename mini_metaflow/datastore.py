"""Local datastore: content-addressed blobs plus JSON run/task metadata.

Layout (under the datastore root, by default ``./.metaflow``)::

    <root>/<flow_name>/
        latest_run
        blobs/<sha256>
        runs/<run_id>/run.json
        runs/<run_id>/steps/<step>/tasks/<task_id>.json
        runs/<run_id>/logs/<step>_<task>_attempt<N>.log
        runs/<run_id>/tmp/

All writes are atomic (temporary file in the same directory + ``os.replace``).
Artifacts are pickled; only workers and the Client API unpickle data.
"""

import hashlib
import json
import os
import pickle
import re
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from .exceptions import DataStoreError, MetaflowNotFound

_SAFE_COMPONENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
_SHA_RE = re.compile(r"^[0-9a-f]{64}$")


def now_iso():
    """Current UTC time as an ISO-8601 string with millisecond precision."""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def resolve_root(root=None):
    """Resolve the datastore root directory.

    Precedence: explicit ``root`` argument, ``MINI_METAFLOW_DATASTORE_ROOT``
    environment variable, then ``./.metaflow`` in the current working directory.
    """
    if root is not None:
        return Path(root)
    env = os.environ.get("MINI_METAFLOW_DATASTORE_ROOT")
    if env:
        return Path(env)
    return Path.cwd() / ".metaflow"


def _json_default(obj):
    if isinstance(obj, datetime):
        return obj.isoformat()
    if isinstance(obj, Path):
        return str(obj)
    raise TypeError("Object of type %s is not JSON serializable" % type(obj).__name__)


def atomic_write_text(path, text):
    """Atomically write ``text`` to ``path`` (UTF-8, tmp file + rename)."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix="." + path.name + ".", suffix=".tmp", dir=str(path.parent)
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def atomic_write_json(path, obj):
    atomic_write_text(
        path,
        json.dumps(obj, indent=2, sort_keys=True, ensure_ascii=False, default=_json_default)
        + "\n",
    )


def read_json(path):
    path = Path(path)
    try:
        with path.open("r", encoding="utf-8") as handle:
            return json.load(handle)
    except FileNotFoundError:
        raise MetaflowNotFound("Metadata file not found: %s" % (path,)) from None
    except ValueError as exc:
        raise DataStoreError("Corrupt JSON in %s: %s" % (path, exc)) from None


def _check_component(value, kind):
    if (
        not isinstance(value, str)
        or not _SAFE_COMPONENT.match(value)
        or value in (".", "..")
        or ".." in value
    ):
        raise DataStoreError("Invalid %s name: %r" % (kind, value))
    return value


def _check_sha(sha):
    if not isinstance(sha, str) or not _SHA_RE.match(sha):
        raise DataStoreError("Invalid artifact hash: %r" % (sha,))
    return sha


class LocalDataStore:
    """File-based datastore for flows, runs, tasks, and artifacts."""

    def __init__(self, root=None):
        self.root = resolve_root(root)

    # -- paths -------------------------------------------------------------

    def flow_dir(self, flow_name):
        _check_component(flow_name, "flow")
        return self.root / flow_name

    def blobs_dir(self, flow_name):
        return self.flow_dir(flow_name) / "blobs"

    def runs_dir(self, flow_name):
        return self.flow_dir(flow_name) / "runs"

    def run_dir(self, flow_name, run_id):
        _check_component(run_id, "run id")
        return self.runs_dir(flow_name) / run_id

    def run_json_path(self, flow_name, run_id):
        return self.run_dir(flow_name, run_id) / "run.json"

    def task_json_path(self, flow_name, run_id, step_name, task_id):
        _check_component(step_name, "step")
        _check_component(task_id, "task id")
        return (
            self.run_dir(flow_name, run_id)
            / "steps"
            / step_name
            / "tasks"
            / (task_id + ".json")
        )

    def run_tmp_dir(self, flow_name, run_id):
        path = self.run_dir(flow_name, run_id) / "tmp"
        path.mkdir(parents=True, exist_ok=True)
        return path

    def log_path(self, flow_name, run_id, step_name, task_id, attempt):
        _check_component(step_name, "step")
        _check_component(task_id, "task id")
        return (
            self.run_dir(flow_name, run_id)
            / "logs"
            / ("%s_%s_attempt%d.log" % (step_name, task_id, attempt))
        )

    # -- blobs -------------------------------------------------------------

    def put_bytes(self, flow_name, data):
        """Store raw bytes under their sha256 digest; return the digest."""
        if not isinstance(data, (bytes, bytearray)):
            raise DataStoreError("put_bytes expects bytes")
        data = bytes(data)
        sha = hashlib.sha256(data).hexdigest()
        target = self.blobs_dir(flow_name) / sha
        if target.exists():
            return sha
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix="." + sha + ".", suffix=".tmp", dir=str(target.parent)
        )
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, target)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        return sha

    def put_artifact(self, flow_name, value):
        """Pickle ``value`` into the blob store; return {'sha', 'size'}."""
        data = pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
        sha = self.put_bytes(flow_name, data)
        return {"sha": sha, "size": len(data)}

    def get_bytes(self, flow_name, sha):
        _check_sha(sha)
        path = self.blobs_dir(flow_name) / sha
        try:
            return path.read_bytes()
        except FileNotFoundError:
            raise MetaflowNotFound("Artifact blob not found: %s" % (sha,)) from None

    def get_artifact(self, flow_name, sha):
        """Unpickle an artifact blob. Only call on locally trusted data."""
        return pickle.loads(self.get_bytes(flow_name, sha))

    def has_blob(self, flow_name, sha):
        _check_sha(sha)
        return (self.blobs_dir(flow_name) / sha).is_file()

    # -- runs --------------------------------------------------------------

    def allocate_run_id(self, flow_name):
        """Atomically claim the next sequential numeric run id for a flow.

        Creates the run directory so concurrent callers cannot claim the same id.
        """
        runs_dir = self.runs_dir(flow_name)
        runs_dir.mkdir(parents=True, exist_ok=True)
        existing = [
            int(p.name)
            for p in runs_dir.iterdir()
            if p.is_dir() and p.name.isdigit() and (p / "run.json").exists()
        ]
        candidate = max(existing, default=0) + 1
        while True:
            run_dir = runs_dir / str(candidate)
            try:
                run_dir.mkdir()
                (run_dir / "steps").mkdir()
                (run_dir / "logs").mkdir()
                return str(candidate)
            except FileExistsError:
                candidate += 1

    def create_run(self, flow_name, metadata):
        """Allocate a run id, write run.json, update latest_run; return id."""
        run_id = self.allocate_run_id(flow_name)
        data = dict(metadata)
        data["flow_name"] = flow_name
        data["run_id"] = run_id
        atomic_write_json(self.run_json_path(flow_name, run_id), data)
        self.write_latest_run(flow_name, run_id)
        return run_id

    def load_run(self, flow_name, run_id):
        return read_json(self.run_json_path(flow_name, run_id))

    def run_exists(self, flow_name, run_id):
        return self.run_json_path(flow_name, run_id).is_file()

    def update_run(self, flow_name, run_id, updates):
        data = self.load_run(flow_name, run_id)
        data.update(updates)
        atomic_write_json(self.run_json_path(flow_name, run_id), data)
        return data

    def list_run_ids(self, flow_name):
        runs_dir = self.runs_dir(flow_name)
        if not runs_dir.is_dir():
            return []
        ids = [
            p.name
            for p in runs_dir.iterdir()
            if p.is_dir() and (p / "run.json").is_file()
        ]
        return sorted(ids, key=lambda r: (0, int(r)) if r.isdigit() else (1, r))

    def write_latest_run(self, flow_name, run_id):
        _check_component(run_id, "run id")
        atomic_write_text(self.flow_dir(flow_name) / "latest_run", run_id + "\n")

    def read_latest_run(self, flow_name):
        path = self.flow_dir(flow_name) / "latest_run"
        try:
            text = path.read_text(encoding="utf-8").strip()
        except FileNotFoundError:
            return None
        return text or None

    def flow_exists(self, flow_name):
        try:
            directory = self.flow_dir(flow_name)
        except DataStoreError:
            return False
        return directory.is_dir() and (
            (directory / "runs").is_dir() or (directory / "blobs").is_dir()
        )

    def list_flows(self):
        if not self.root.is_dir():
            return []
        flows = []
        for child in self.root.iterdir():
            if child.is_dir() and not child.name.startswith("."):
                if (child / "runs").is_dir() or (child / "blobs").is_dir():
                    flows.append(child.name)
        return sorted(flows)

    # -- tasks -------------------------------------------------------------

    def write_task(self, flow_name, run_id, step_name, task_id, metadata):
        path = self.task_json_path(flow_name, run_id, step_name, task_id)
        data = dict(metadata)
        data.setdefault("flow_name", flow_name)
        data.setdefault("run_id", run_id)
        data.setdefault("step_name", step_name)
        data.setdefault("task_id", task_id)
        atomic_write_json(path, data)
        return data

    def load_task(self, flow_name, run_id, step_name, task_id):
        return read_json(self.task_json_path(flow_name, run_id, step_name, task_id))

    def task_exists(self, flow_name, run_id, step_name, task_id):
        return self.task_json_path(flow_name, run_id, step_name, task_id).is_file()

    def list_step_names(self, flow_name, run_id):
        steps_dir = self.run_dir(flow_name, run_id) / "steps"
        if not steps_dir.is_dir():
            return []
        return sorted(p.name for p in steps_dir.iterdir() if p.is_dir())

    def list_task_ids(self, flow_name, run_id, step_name):
        tasks_dir = self.run_dir(flow_name, run_id) / "steps" / step_name / "tasks"
        if not tasks_dir.is_dir():
            return []
        return sorted(p.stem for p in tasks_dir.iterdir() if p.suffix == ".json")

    def list_tasks(self, flow_name, run_id, step_name=None):
        steps = [step_name] if step_name else self.list_step_names(flow_name, run_id)
        tasks = []
        for step in steps:
            for task_id in self.list_task_ids(flow_name, run_id, step):
                tasks.append(self.load_task(flow_name, run_id, step, task_id))
        return tasks
