"""The ``current`` object: metadata about the currently executing task."""

import getpass
from contextlib import contextmanager
from contextvars import ContextVar

_ctx_var = ContextVar("mini_metaflow_current", default=None)


class _Current:
    """Read-only view over the active task context."""

    def _ctx(self):
        return _ctx_var.get()

    @property
    def is_running_flow(self):
        return self._ctx() is not None

    def _get(self, key, default=None):
        ctx = self._ctx()
        if ctx is None:
            return default
        return ctx.get(key, default)

    @property
    def flow_name(self):
        return self._get("flow_name")

    @property
    def run_id(self):
        return self._get("run_id")

    @property
    def step_name(self):
        return self._get("step_name")

    @property
    def task_id(self):
        return self._get("task_id")

    @property
    def retry_count(self):
        return self._get("retry_count", 0)

    @property
    def origin_run_id(self):
        return self._get("origin_run_id")

    @property
    def pathspec(self):
        parts = (
            self.flow_name,
            self.run_id,
            self.step_name,
            self.task_id,
        )
        if any(p is None for p in parts):
            return None
        return "/".join(str(p) for p in parts)

    @property
    def namespace(self):
        ctx = self._ctx()
        if ctx is None:
            return None
        return ctx.get("namespace", "")

    @property
    def username(self):
        ctx = self._ctx()
        if ctx is None:
            return getpass.getuser()
        return ctx.get("username") or getpass.getuser()

    @property
    def tempdir(self):
        return self._get("tempdir")

    def __repr__(self):
        if not self.is_running_flow:
            return "<current: not running a flow>"
        return "<current: %s>" % (self.pathspec,)


current = _Current()


@contextmanager
def running_context(**fields):
    """Bind a task context for the duration of the block (used by the worker)."""
    token = _ctx_var.set(dict(fields))
    try:
        yield current
    finally:
        _ctx_var.reset(token)
