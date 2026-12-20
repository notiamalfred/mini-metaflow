"""Step and failure-handling decorators."""

import keyword
import re

from .exceptions import MetaflowException

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def step(func=None, *, start=False, end=False):
    """Mark a method as a flow step.

    Supports ``@step``, ``@step(start=True)``, and ``@step(end=True)``.
    """

    def decorate(f):
        if not callable(f):
            raise TypeError("@step can only decorate callables")
        setattr(f, "_mini_step", True)
        setattr(f, "_mini_start", bool(start))
        setattr(f, "_mini_end", bool(end))
        return f

    if func is None:
        return decorate
    return decorate(func)


def retry(times=3, minutes_between_retries=2):
    """Retry a failing step task ``times`` times (default 3).

    ``minutes_between_retries`` is the delay between attempts (default 2, as in
    Metaflow; tests use 0 for speed).
    """
    if isinstance(times, bool) or not isinstance(times, int) or times < 0:
        raise MetaflowException("@retry times must be a non-negative integer")
    if (
        isinstance(minutes_between_retries, bool)
        or not isinstance(minutes_between_retries, (int, float))
        or minutes_between_retries < 0
    ):
        raise MetaflowException(
            "@retry minutes_between_retries must be a non-negative number"
        )

    def decorate(f):
        if not callable(f):
            raise TypeError("@retry can only decorate callables")
        setattr(
            f,
            "_mini_retry",
            {
                "times": int(times),
                "minutes_between_retries": minutes_between_retries,
            },
        )
        return f

    return decorate


def catch(var=None, print_exception=True):
    """Catch a failing step after retries are exhausted and continue the flow.

    If ``var`` is given, a picklable ``CaughtException`` snapshot is stored as
    an artifact under that name (``None`` when the step succeeds normally).
    """
    if var is not None:
        if (
            not isinstance(var, str)
            or not _IDENT_RE.match(var)
            or keyword.iskeyword(var)
            or var.startswith("_")
        ):
            raise MetaflowException(
                "@catch var must be a public valid Python identifier, got %r" % (var,)
            )
    if not isinstance(print_exception, bool):
        raise MetaflowException("@catch print_exception must be a bool")

    def decorate(f):
        if not callable(f):
            raise TypeError("@catch can only decorate callables")
        setattr(
            f,
            "_mini_catch",
            {"var": var, "print_exception": print_exception},
        )
        return f

    return decorate


def is_step_function(func):
    return callable(func) and bool(getattr(func, "_mini_step", False))


def get_retry_spec(func):
    return getattr(func, "_mini_retry", None)


def get_catch_spec(func):
    return getattr(func, "_mini_catch", None)
