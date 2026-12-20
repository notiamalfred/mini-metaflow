"""Read-only Client API over the local datastore.

Object hierarchy: ``Metaflow -> Flow -> Run -> Step -> Task -> DataArtifact``.
Objects can be constructed from their parent, by bracketing children, or from a
pathspec string such as ``"Flow/3/train/00002"``.
"""

from datetime import datetime

from .datastore import LocalDataStore
from .exceptions import MetaflowException, MetaflowNotFound


class _CallableList(list):
    """List that is also callable (``run.steps()``) for Metaflow-style access."""

    def __call__(self):
        return list(self)


def _parse_dt(value):
    if value is None or isinstance(value, datetime):
        return value
    try:
        return datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None


def _split_pathspec(pathspec, count, class_name, example):
    if not isinstance(pathspec, str):
        raise MetaflowException(
            "%s expects a pathspec string like %r" % (class_name, example)
        )
    raw = pathspec.strip("/")
    parts = raw.split("/") if raw else []
    if len(parts) != count or any(not part for part in parts):
        raise MetaflowException(
            "%s pathspec must have %d component(s) like %r, got %r"
            % (class_name, count, example, pathspec)
        )
    return parts


class _ClientObject:
    def __init__(self, components, store=None):
        object.__setattr__(self, "_store", store or LocalDataStore())
        object.__setattr__(self, "_path_components", tuple(components))

    @property
    def pathspec(self):
        return "/".join(str(p) for p in self._path_components)

    @property
    def path_components(self):
        return list(self._path_components)

    @property
    def created_at(self):
        return None

    def __repr__(self):
        return "<%s %s>" % (type(self).__name__, self.pathspec)

    def __str__(self):
        return self.pathspec


class DataArtifact(_ClientObject):
    """One artifact value produced by a Task."""

    def __init__(self, task_or_pathspec, name=None, store=None):
        if isinstance(task_or_pathspec, Task):
            task = task_or_pathspec
            if name is None:
                raise MetaflowException("DataArtifact requires an artifact name")
            self._task = task
            self._name = name
            self._store = task._store
            self._path_components = tuple(task.path_components) + (name,)
        else:
            parts = _split_pathspec(
                task_or_pathspec, 5, "DataArtifact", "FlowName/1/step/00001/artifact"
            )
            self._task = Task("/".join(parts[:4]), _store=store)
            self._name = parts[4]
            self._store = store or self._task._store
            self._path_components = tuple(parts)
        if self._name not in (self._task.meta.get("artifacts") or {}):
            raise MetaflowNotFound(
                "DataArtifact(%r) does not exist" % (self.pathspec,)
            )
        self._loaded = False
        self._value = None
        self._sha = None

    @property
    def task(self):
        return self._task

    @property
    def parent(self):
        return self._task

    @property
    def name(self):
        return self._name

    @property
    def created_at(self):
        return self._task.created_at

    @property
    def _meta_entry(self):
        artifacts = self._task.meta.get("artifacts") or {}
        if self._name not in artifacts:
            raise MetaflowNotFound(
                "Task %s has no artifact %r" % (self._task.pathspec, self._name)
            )
        return artifacts[self._name]

    @property
    def sha(self):
        if self._sha is None:
            entry = self._meta_entry
            self._sha = entry["sha"] if isinstance(entry, dict) else entry
        return self._sha

    @property
    def size(self):
        entry = self._meta_entry
        return entry.get("size") if isinstance(entry, dict) else None

    @property
    def data(self):
        if not self._loaded:
            sha = self.sha
            self._value = self._store.get_artifact(
                self._task.flow_name, sha
            )
            self._loaded = True
        return self._value


class _TaskData:
    """Attribute-style container returned by ``Task.data``."""

    def __init__(self, task):
        object.__setattr__(self, "_task", task)

    def __getattribute__(self, name):
        # Artifact names take precedence over convenience methods such as items().
        if not name.startswith("_"):
            try:
                task = object.__getattribute__(self, "_task")
                if name in (task.meta.get("artifacts") or {}):
                    return task[name].data
            except AttributeError:
                pass
        return object.__getattribute__(self, name)

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        task = object.__getattribute__(self, "_task")
        try:
            return task[name].data
        except (KeyError, MetaflowNotFound):
            raise AttributeError(
                "Task %s has no artifact %r" % (task.pathspec, name)
            ) from None

    def __getitem__(self, name):
        return self._task[name].data

    def __contains__(self, name):
        return name in (self._task.meta.get("artifacts") or {})

    def keys(self):
        return list((self._task.meta.get("artifacts") or {}).keys())

    def items(self):
        return [(name, self[name]) for name in self.keys()]

    def to_dict(self):
        return {name: self[name] for name in self.keys()}

    def __iter__(self):
        return iter(self.keys())

    def __len__(self):
        return len(self.keys())

    def __repr__(self):
        return "<Task.data %s keys=%r>" % (
            self._task.pathspec,
            sorted(self.keys()),
        )


class TaskArtifacts:
    """Attribute- and iteration-friendly view of a task's DataArtifacts.

    Iterating yields ``DataArtifact`` objects (matching Metaflow); attribute
    access (``task.artifacts.z``) and key lookup return a ``DataArtifact``.
    """

    def __init__(self, task):
        self._task = task
        self._names = list((task.meta.get("artifacts") or {}).keys())

    def __getattribute__(self, name):
        # Artifact names take precedence over mapping helpers.
        if not name.startswith("_"):
            try:
                names = object.__getattribute__(self, "_names")
                task = object.__getattribute__(self, "_task")
                if name in names:
                    return task[name]
            except AttributeError:
                pass
        return object.__getattribute__(self, name)

    def __iter__(self):
        return iter([self._task[name] for name in self._names])

    def __len__(self):
        return len(self._names)

    def __contains__(self, name):
        return name in self._names

    def __getitem__(self, name):
        if name not in self._names:
            raise KeyError(name)
        return self._task[name]

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        names = object.__getattribute__(self, "_names")
        if name in names:
            return object.__getattribute__(self, "_task")[name]
        raise AttributeError("Task has no artifact %r" % (name,))

    def keys(self):
        return list(self._names)

    def values(self):
        return [self._task[name] for name in self._names]

    def items(self):
        return [(name, self._task[name]) for name in self._names]

    def __repr__(self):
        return "<TaskArtifacts %s>" % (", ".join(self._names),)


class Task(_ClientObject):
    def __init__(self, pathspec, _store=None):
        parts = _split_pathspec(
            pathspec, 4, "Task", "FlowName/1/step/00001"
        )
        super().__init__(parts, _store)
        if not self._store.task_exists(parts[0], parts[1], parts[2], parts[3]):
            raise MetaflowNotFound("Task(%r) does not exist" % (pathspec,))
        self._artifact_cache = {}

    @property
    def flow_name(self):
        return self._path_components[0]

    @property
    def run_id(self):
        return self._path_components[1]

    @property
    def step_name(self):
        return self._path_components[2]

    @property
    def id(self):
        return self._path_components[3]

    @property
    def task_id(self):
        return self.id

    @property
    def meta(self):
        return self._store.load_task(
            self.flow_name, self.run_id, self.step_name, self.id
        )

    @property
    def step(self):
        return Step("/".join(self._path_components[:3]), _store=self._store)

    @property
    def run(self):
        return Run("/".join(self._path_components[:2]), _store=self._store)

    @property
    def parent(self):
        return self.step

    @property
    def created_at(self):
        return _parse_dt(self.meta.get("created_at"))

    @property
    def finished_at(self):
        return _parse_dt(self.meta.get("finished_at"))

    @property
    def successful(self):
        meta = self.meta
        return meta.get("status") == "successful" and not meta.get("caught", False)

    @property
    def finished(self):
        # Matches Metaflow: caught fallback tasks count as finished, while
        # failed tasks report finished=False even though finished_at is set.
        return self.meta.get("status") == "successful"

    @property
    def exception(self):
        if self.meta.get("status") != "failed":
            return None
        return self.meta.get("error")

    @property
    def attempts(self):
        return list(self.meta.get("attempts") or [])

    @property
    def artifacts(self):
        return TaskArtifacts(self)

    @property
    def data(self):
        return _TaskData(self)

    def __getitem__(self, name):
        names = self.meta.get("artifacts") or {}
        if name not in names:
            raise KeyError(name)
        artifact = self._artifact_cache.get(name)
        if artifact is None:
            artifact = DataArtifact(self, name)
            self._artifact_cache[name] = artifact
        return artifact

    def __iter__(self):
        return iter(self.artifacts.values())

    def __contains__(self, name):
        return name in (self.meta.get("artifacts") or {})


class Step(_ClientObject):
    def __init__(self, pathspec, _store=None):
        parts = _split_pathspec(pathspec, 3, "Step", "FlowName/1/step")
        super().__init__(parts, _store)
        if parts[2] not in self._store.list_step_names(parts[0], parts[1]):
            raise MetaflowNotFound("Step(%r) does not exist" % (pathspec,))

    @property
    def flow_name(self):
        return self._path_components[0]

    @property
    def run_id(self):
        return self._path_components[1]

    @property
    def id(self):
        return self._path_components[2]

    @property
    def name(self):
        return self._path_components[2]

    @property
    def step_name(self):
        return self.name

    @property
    def run(self):
        return Run("/".join(self._path_components[:2]), _store=self._store)

    @property
    def parent(self):
        return self.run

    @property
    def tasks(self):
        task_ids = self._store.list_task_ids(
            self.flow_name, self.run_id, self.name
        )
        return _CallableList(
            Task(self.pathspec + "/" + tid, _store=self._store) for tid in task_ids
        )

    @property
    def task(self):
        tasks = self.tasks
        return tasks[0] if tasks else None

    @property
    def created_at(self):
        stamps = [
            t.created_at for t in self.tasks if t.created_at is not None
        ]
        return min(stamps) if stamps else None

    @property
    def finished_at(self):
        tasks = self.tasks
        if not tasks:
            return None
        stamps = [t.finished_at for t in tasks]
        if any(stamp is None for stamp in stamps):
            return None
        return max(stamps)

    def __iter__(self):
        return iter(self.tasks)

    def __len__(self):
        return len(self.tasks)

    def __getitem__(self, task_id):
        task_id = str(task_id)
        if task_id not in self._store.list_task_ids(
            self.flow_name, self.run_id, self.name
        ):
            raise KeyError(task_id)
        return Task(self.pathspec + "/" + task_id, _store=self._store)


class Run(_ClientObject):
    def __init__(self, pathspec, _store=None):
        parts = _split_pathspec(pathspec, 2, "Run", "FlowName/1")
        super().__init__(parts, _store)
        if not self._store.run_exists(parts[0], parts[1]):
            raise MetaflowNotFound("Run(%r) does not exist" % (pathspec,))

    @property
    def flow_name(self):
        return self._path_components[0]

    @property
    def id(self):
        return self._path_components[1]

    @property
    def meta(self):
        return self._store.load_run(self.flow_name, self.id)

    @property
    def flow(self):
        return Flow(self.flow_name, _store=self._store)

    @property
    def parent(self):
        return self.flow

    @property
    def status(self):
        return self.meta.get("status")

    @property
    def successful(self):
        return self.meta.get("status") == "successful"

    @property
    def finished(self):
        # Matches Metaflow's local run metadata: failed runs are not "finished".
        return self.meta.get("status") == "successful"

    @property
    def created_at(self):
        return _parse_dt(self.meta.get("created_at"))

    @property
    def finished_at(self):
        if self.meta.get("status") != "successful":
            return None
        return _parse_dt(self.meta.get("finished_at"))

    @property
    def parameters(self):
        return dict(self.meta.get("parameters") or {})

    @property
    def origin_pathspec(self):
        origin = self.meta.get("resumed_from")
        if not origin:
            return None
        return "%s/%s" % (self.flow_name, origin)

    @property
    def steps(self):
        names = self._store.list_step_names(self.flow_name, self.id)
        return _CallableList(
            Step(self.pathspec + "/" + name, _store=self._store) for name in names
        )

    @property
    def end_task(self):
        meta = self.meta
        end_task_id = meta.get("end_task_id")
        if not end_task_id:
            return None
        step_name = meta.get("end_step_name")
        if not step_name:
            for task in self._store.list_tasks(self.flow_name, self.id):
                if task.get("task_id") == end_task_id:
                    step_name = task.get("step_name")
                    break
        if not step_name:
            return None
        return Task(
            "%s/%s/%s" % (self.pathspec, step_name, end_task_id),
            _store=self._store,
        )

    @property
    def data(self):
        task = self.end_task
        if task is None:
            raise MetaflowException(
                "Run %s has no end task (status=%s)" % (self.pathspec, self.status)
            )
        return task.data

    def __iter__(self):
        return iter(self.steps)

    def __len__(self):
        return len(self.steps)

    def __getitem__(self, step_name):
        if step_name not in self._store.list_step_names(self.flow_name, self.id):
            raise KeyError(step_name)
        return Step(self.pathspec + "/" + step_name, _store=self._store)


class Flow(_ClientObject):
    def __init__(self, pathspec, _store=None):
        parts = _split_pathspec(pathspec, 1, "Flow", "FlowName")
        super().__init__(parts, _store)
        if not self._store.flow_exists(parts[0]):
            raise MetaflowNotFound("Flow(%r) does not exist" % (pathspec,))

    @property
    def id(self):
        return self._path_components[0]

    @property
    def name(self):
        return self._path_components[0]

    @property
    def parent(self):
        return None

    @property
    def runs(self):
        run_ids = list(reversed(self._store.list_run_ids(self.name)))
        return _CallableList(
            Run("%s/%s" % (self.name, rid), _store=self._store) for rid in run_ids
        )

    @property
    def latest_run(self):
        latest = self._store.read_latest_run(self.name)
        if latest and self._store.run_exists(self.name, latest):
            return Run("%s/%s" % (self.name, latest), _store=self._store)
        ids = self._store.list_run_ids(self.name)
        if not ids:
            return None
        return Run("%s/%s" % (self.name, ids[-1]), _store=self._store)

    @property
    def latest_successful_run(self):
        for run in self.runs:
            try:
                if run.successful:
                    return run
            except MetaflowNotFound:
                continue
        return None

    @property
    def created_at(self):
        stamps = []
        for run in self.runs:
            try:
                if run.created_at is not None:
                    stamps.append(run.created_at)
            except MetaflowNotFound:
                continue
        return min(stamps) if stamps else None

    def __iter__(self):
        return iter(self.runs)

    def __len__(self):
        return len(self.runs)

    def __getitem__(self, run_id):
        run_id = str(run_id)
        if not self._store.run_exists(self.name, run_id):
            raise KeyError(run_id)
        return Run("%s/%s" % (self.name, run_id), _store=self._store)


class Metaflow:
    """Root of the Client API: lists all flows in the datastore."""

    def __init__(self, root=None, _store=None):
        self._store = _store or LocalDataStore(root)

    @property
    def flows(self):
        return _CallableList(
            Flow(name, _store=self._store) for name in self._store.list_flows()
        )

    def __iter__(self):
        return iter(self.flows)

    def __getitem__(self, name):
        return Flow(name, _store=self._store)

    def __len__(self):
        return len(self.flows)

    def __repr__(self):
        return "<Metaflow>"
