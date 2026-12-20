"""FlowSpec: the user-facing DSL base class and runtime helpers."""

from .decorators import is_step_function
from .exceptions import (
    InvalidNextException,
    MetaflowException,
    MissingInMergeArtifactsException,
    ParameterError,
    UnhandledInMergeArtifactsException,
)
from .parameters import Parameter

_FLOWSPEC_RESERVED_ATTRS = frozenset(
    {
        "next",
        "input",
        "index",
        "foreach_stack",
        "merge_artifacts",
        "name",
    }
)


class _ParameterDescriptor:
    """Read-only data descriptor exposing a resolved Parameter on task instances."""

    def __init__(self, attr_name, param):
        self.attr_name = attr_name
        self.param = param

    def __get__(self, obj, owner=None):
        if obj is None:
            return self.param
        params = obj.__dict__.get("_mini_params")
        if params is None or self.attr_name not in params:
            raise AttributeError(
                "Parameter %r is only available inside a running task"
                % (self.attr_name,)
            )
        return params[self.attr_name]

    def __set__(self, obj, value):
        raise AttributeError(
            "Parameter %r is read-only and cannot be reassigned"
            % (self.attr_name,)
        )

    def __repr__(self):
        return "<ParameterDescriptor %s=%r>" % (self.attr_name, self.param)


class FlowSpecMeta(type):
    """Collect @step methods and Parameter declarations on flow classes."""

    def __new__(mcls, name, bases, namespace):
        cls = super().__new__(mcls, name, bases, namespace)
        params = {}
        steps = {}
        for base in reversed(cls.__mro__):
            if base is object:
                continue
            base_params = base.__dict__.get("_parameters_dict")
            if base_params:
                params.update(base_params)
            for attr, val in base.__dict__.items():
                if isinstance(val, Parameter):
                    params[attr] = val
                elif is_step_function(val):
                    steps[attr] = val
        for attr, val in namespace.items():
            if attr in steps and not is_step_function(val) and not isinstance(
                val, Parameter
            ):
                steps.pop(attr, None)

        for attr, param in params.items():
            if attr.startswith("_"):
                raise ParameterError(
                    "Parameter attribute %r may not start with an underscore"
                    % (attr,)
                )
            if attr in _FLOWSPEC_RESERVED_ATTRS:
                raise ParameterError(
                    "Parameter attribute %r conflicts with a FlowSpec attribute; "
                    "rename the class variable" % (attr,)
                )
            if attr in steps:
                raise ParameterError(
                    "Parameter attribute %r conflicts with a @step method of the "
                    "same name" % (attr,)
                )

        for attr, val in namespace.items():
            if isinstance(val, Parameter):
                type.__setattr__(cls, attr, _ParameterDescriptor(attr, val))
        type.__setattr__(cls, "_parameters_dict", params)
        type.__setattr__(cls, "_step_names", sorted(steps))
        return cls


class Branch:
    """One incoming branch at a join step, exposing artifacts as attributes."""

    def __init__(self, step_name, artifacts, artifact_shas, foreach_stack=None):
        object.__setattr__(self, "_step_name", step_name)
        object.__setattr__(self, "_artifacts", dict(artifacts))
        object.__setattr__(self, "_shas", dict(artifact_shas or {}))
        object.__setattr__(self, "_foreach_stack", list(foreach_stack or []))

    @property
    def step_name(self):
        return self._step_name

    @property
    def input(self):
        stack = object.__getattribute__(self, "_foreach_stack")
        return stack[-1][2] if stack else None

    @property
    def index(self):
        stack = object.__getattribute__(self, "_foreach_stack")
        return stack[-1][0] if stack else None

    def foreach_stack(self):
        stack = object.__getattribute__(self, "_foreach_stack")
        return [(idx, size, value) for idx, size, value in stack]

    def __getattr__(self, name):
        artifacts = object.__getattribute__(self, "_artifacts")
        if name in artifacts:
            return artifacts[name]
        raise AttributeError(
            "Branch %r has no artifact %r" % (self._step_name, name)
        )

    def __getitem__(self, name):
        try:
            return self._artifacts[name]
        except KeyError:
            raise AttributeError(
                "Branch %r has no artifact %r" % (self._step_name, name)
            ) from None

    def __repr__(self):
        return "<Branch step=%r artifacts=%s>" % (
            self._step_name,
            sorted(self._artifacts),
        )


class Inputs:
    """The ``inputs`` object passed to a join step."""

    def __init__(self, branches):
        branches = list(branches)
        by_step = {}
        for branch in branches:
            by_step.setdefault(branch.step_name, []).append(branch)
        object.__setattr__(self, "_branches", branches)
        object.__setattr__(self, "_by_step", by_step)

    def __iter__(self):
        return iter(self._branches)

    def __len__(self):
        return len(self._branches)

    def __getitem__(self, key):
        if isinstance(key, int):
            return self._branches[key]
        if isinstance(key, str):
            return getattr(self, key)
        raise KeyError(key)

    def __getattr__(self, name):
        by_step = object.__getattribute__(self, "_by_step")
        matches = by_step.get(name)
        if not matches:
            raise AttributeError("Join inputs have no branch from step %r" % (name,))
        if len(matches) > 1:
            raise AttributeError(
                "Multiple inputs come from step %r (foreach); iterate over "
                "inputs instead of using attribute access" % (name,)
            )
        return matches[0]

    def __repr__(self):
        return "<Inputs branches=%r>" % ([b.step_name for b in self._branches],)


class FlowSpec(metaclass=FlowSpecMeta):
    """Base class for flows. Subclass it, mark methods with @step, and call
    ``MyFlow()`` under ``if __name__ == '__main__'``."""

    def __init__(self, args=None):
        from .cli import main

        raise SystemExit(main(type(self), argv=args))

    # -- task-mode construction (used by the worker; no CLI parsing) -------

    @classmethod
    def _task_instance(
        cls,
        parameters=None,
        artifacts=None,
        foreach_stack=None,
        step_name=None,
        is_join=False,
        valid_steps=None,
    ):
        obj = cls.__new__(cls)
        object.__setattr__(obj, "_mini_params", dict(parameters or {}))
        object.__setattr__(obj, "_mini_flow_name", cls.__name__)
        object.__setattr__(obj, "_mini_step_name", step_name)
        object.__setattr__(obj, "_mini_foreach_stack", list(foreach_stack or []))
        object.__setattr__(obj, "_mini_transition", None)
        object.__setattr__(obj, "_mini_is_join", bool(is_join))
        object.__setattr__(obj, "_mini_valid_steps", set(valid_steps or []))
        # Like Metaflow, every flow instance exposes self.name == flow class name.
        object.__setattr__(obj, "name", cls.__name__)
        for name, value in (artifacts or {}).items():
            if name in obj._mini_params:
                continue
            object.__setattr__(obj, name, value)
        return obj

    # -- foreach helpers ---------------------------------------------------

    @property
    def input(self):
        stack = self.__dict__.get("_mini_foreach_stack") or []
        return stack[-1][2] if stack else None

    @property
    def index(self):
        stack = self.__dict__.get("_mini_foreach_stack") or []
        return stack[-1][0] if stack else None

    def foreach_stack(self):
        stack = self.__dict__.get("_mini_foreach_stack") or []
        return [(idx, size, value) for idx, size, value in stack]

    # -- transitions -------------------------------------------------------

    def _step_target_name(self, target):
        func = getattr(target, "__func__", target)
        bound_self = getattr(target, "__self__", None)
        if bound_self is not None and bound_self is not self:
            raise InvalidNextException(
                "self.next() target is bound to a different flow instance"
            )
        if not callable(func) or not getattr(func, "_mini_step", False):
            raise InvalidNextException(
                "self.next() target %r is not a @step method of %s"
                % (target, type(self).__name__)
            )
        name = getattr(func, "__name__", None)
        valid = self.__dict__.get("_mini_valid_steps")
        if valid and name not in valid:
            raise InvalidNextException(
                "self.next() target %r is not a known step of the flow" % (name,)
            )
        return name

    def next(self, *args, **kwargs):
        """Record the transition to the next step(s) at the end of a step."""
        if self.__dict__.get("_mini_transition") is not None:
            raise InvalidNextException(
                "self.next() was called more than once in step %r"
                % (self.__dict__.get("_mini_step_name"),)
            )
        if not args:
            raise InvalidNextException(
                "self.next() requires at least one destination step"
            )
        step_name = self.__dict__.get("_mini_step_name")

        # Switch: self.next({key: self.step, ...}, condition='var')
        if len(args) == 1 and isinstance(args[0], dict):
            if set(kwargs) != {"condition"}:
                raise InvalidNextException(
                    "Switch transitions require exactly the condition= keyword"
                )
            condition = kwargs["condition"]
            if not isinstance(condition, str) or not condition:
                raise InvalidNextException(
                    "Switch condition must be a non-empty string artifact name"
                )
            cases = {}
            for key, target in args[0].items():
                cases[key] = self._step_target_name(target)
            if len(cases) < 2:
                raise InvalidNextException(
                    "Switch transitions require a dictionary with at least two cases"
                )
            if not hasattr(self, condition):
                raise InvalidNextException(
                    "Switch condition artifact %r is not defined on self"
                    % (condition,)
                )
            value = getattr(self, condition)
            try:
                chosen = cases[value]
            except (KeyError, TypeError):
                raise RuntimeError(
                    "Switch condition %r=%r does not match any case key (%s)"
                    % (condition, value, ", ".join(repr(k) for k in cases))
                ) from None
            self.__dict__["_mini_transition"] = {
                "kind": "switch",
                "targets": [chosen],
                "condition": condition,
            }
            return

        if any(isinstance(arg, dict) for arg in args):
            raise InvalidNextException(
                "A switch dictionary must be the only positional argument to "
                "self.next() and requires condition='var'"
            )
        targets = [self._step_target_name(arg) for arg in args]
        bad_kwargs = set(kwargs) - {"foreach"}
        if bad_kwargs:
            raise InvalidNextException(
                "Unknown keyword argument(s) to self.next(): %s"
                % ", ".join(sorted(bad_kwargs))
            )

        if "foreach" in kwargs:
            if len(targets) != 1:
                raise InvalidNextException(
                    "Foreach transitions must specify exactly one destination step"
                )
            var = kwargs["foreach"]
            if not isinstance(var, str) or not var:
                raise InvalidNextException(
                    "foreach= must be a non-empty string artifact name"
                )
            if not hasattr(self, var):
                raise InvalidNextException(
                    "Foreach artifact %r is not defined on self" % (var,)
                )
            self.__dict__["_mini_transition"] = {
                "kind": "foreach",
                "targets": targets,
                "foreach": var,
            }
            return

        if len(targets) == 1:
            self.__dict__["_mini_transition"] = {
                "kind": "linear",
                "targets": targets,
            }
        else:
            if len(set(targets)) != len(targets):
                raise InvalidNextException(
                    "Static branch targets must be distinct steps"
                )
            self.__dict__["_mini_transition"] = {
                "kind": "split",
                "targets": targets,
            }

    # -- artifact merging at joins ----------------------------------------

    def merge_artifacts(self, inputs, include=None, exclude=None):
        """Propagate unambiguous artifacts from incoming join branches onto self."""
        if not self.__dict__.get("_mini_is_join"):
            raise MetaflowException(
                "merge_artifacts can only be called in a join step"
            )
        if not isinstance(inputs, Inputs):
            raise MetaflowException(
                "merge_artifacts expects the inputs argument of a join step"
            )
        if include is not None and exclude is not None:
            raise MetaflowException(
                "merge_artifacts: cannot specify both include and exclude"
            )
        if include is not None:
            include = set(include)
            if not all(isinstance(n, str) for n in include):
                raise MetaflowException("merge_artifacts: include must be names")
        if exclude is not None:
            exclude = set(exclude)
            if not all(isinstance(n, str) for n in exclude):
                raise MetaflowException("merge_artifacts: exclude must be names")

        params = self.__dict__.get("_mini_params") or {}
        branches = inputs._branches
        all_names = set()
        for branch in branches:
            all_names.update(branch._artifacts)
        all_names -= set(params)
        all_names = {n for n in all_names if not n.startswith("_")}

        if include is not None:
            missing = sorted(
                n
                for n in include
                if n not in all_names and n not in self.__dict__
            )
            if missing:
                raise MissingInMergeArtifactsException(
                    "merge_artifacts: included artifact(s) missing from inputs: %s"
                    % ", ".join(missing),
                    missing_names=missing,
                )
            candidates = include
        else:
            candidates = all_names
        if exclude is not None:
            candidates = candidates - exclude

        conflicts = {}
        for name in sorted(candidates):
            if name in self.__dict__:
                continue
            present = [
                (branch, branch._artifacts[name])
                for branch in branches
                if name in branch._artifacts
            ]
            if not present:
                continue
            shas = []
            for branch, _ in present:
                sha = branch._shas.get(name)
                if sha is None:
                    sha = "value:" + repr(branch._artifacts[name])
                shas.append(sha)
            if len(set(shas)) == 1:
                object.__setattr__(self, name, present[0][1])
            else:
                conflicts[name] = [b.step_name for b, _ in present]

        if conflicts:
            details = "; ".join(
                "%s (from %s)" % (name, ", ".join(steps))
                for name, steps in sorted(conflicts.items())
            )
            raise UnhandledInMergeArtifactsException(
                "merge_artifacts: step %r received conflicting values for: %s. "
                "Set these artifacts explicitly in the join step or pass "
                "exclude=[...]." % (self.__dict__.get("_mini_step_name"), details),
                conflict_names=sorted(conflicts),
            )

    # -- artifact capture (worker) ----------------------------------------

    def _capture_artifacts(self):
        result = dict(self.__dict__.get("_mini_params") or {})
        for name, value in self.__dict__.items():
            if name.startswith("_"):
                continue
            result[name] = value
        return result
