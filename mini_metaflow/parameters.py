"""Flow parameters: type inference, CLI coercion, defaults and validation."""

import json
import re

from .exceptions import ParameterError


class JSONTypeClass:
    """Marker type: parse the CLI/default value as JSON."""

    def __repr__(self):
        return "JSONType"


JSONType = JSONTypeClass()

# Names used by mini_metaflow CLI options; a Parameter may not shadow them.
RESERVED_PARAMETER_NAMES = frozenset(
    {
        "namespace",
        "obj",
        "tags",
        "decospecs",
        "run-id-file",
        "max-num-splits",
        "max-workers",
        "max-log-size",
        "user-namespace",
        "run-id",
        "task-id",
        "runner-attribute-file",
        "help",
    }
)

_PARAM_NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]*$")
_TRUE_STRINGS = frozenset({"true", "1", "yes", "y", "on", "t"})
_FALSE_STRINGS = frozenset({"false", "0", "no", "n", "off", "f"})


def parse_bool(raw, param_name):
    """Convert a CLI string (or bool) into a bool, or raise ParameterError."""
    if isinstance(raw, bool):
        return raw
    if not isinstance(raw, str):
        raise ParameterError(
            "Parameter --%s: expected a boolean, got %r" % (param_name, raw)
        )
    lowered = raw.strip().lower()
    if lowered in _TRUE_STRINGS:
        return True
    if lowered in _FALSE_STRINGS:
        return False
    raise ParameterError(
        "Parameter --%s: expected a boolean (true/false), got %r"
        % (param_name, raw)
    )


def _is_json_type(type_arg):
    return type_arg is JSONType or isinstance(type_arg, JSONTypeClass) or (
        isinstance(type_arg, type) and issubclass(type_arg, JSONTypeClass)
    )


class Parameter:
    """A typed, read-only flow input declared as a class attribute on a FlowSpec.

    ``name`` is the user-visible CLI flag (``--name``); the class attribute name
    is the artifact name exposed on ``self`` in every step. The value type is
    inferred from ``default`` when ``type`` is omitted (defaulting to ``str``).
    """

    def __init__(
        self,
        name,
        default=None,
        type=None,
        help=None,
        required=None,
        show_default=None,
        **kwargs
    ):
        if kwargs:
            raise ParameterError(
                "Unsupported Parameter option(s) for %r: %s"
                % (name, ", ".join(sorted(kwargs)))
            )
        if not isinstance(name, str) or not _PARAM_NAME_RE.match(name):
            raise ParameterError(
                "Invalid parameter name %r: use letters, digits, '_' or '-', "
                "starting with a letter" % (name,)
            )
        normalized = name.replace("_", "-")
        if name in RESERVED_PARAMETER_NAMES or normalized in RESERVED_PARAMETER_NAMES:
            raise ParameterError(
                "Parameter name %r is reserved by the mini_metaflow CLI" % (name,)
            )
        if help is not None and not isinstance(help, str):
            raise ParameterError("Parameter %r: help must be a string" % (name,))

        self.name = name
        self.default = default
        self.help = help
        self.required = bool(required) if required is not None else False
        self.show_default = True if show_default is None else bool(show_default)
        self.type = self._resolve_type(name, type, default)
        self._default_value = self._convert_default(name, default)

    # -- type handling -----------------------------------------------------

    @staticmethod
    def _resolve_type(name, type_arg, default):
        if type_arg is not None:
            if _is_json_type(type_arg):
                return JSONType
            if type_arg in (str, int, float, bool):
                return type_arg
            raise ParameterError(
                "Parameter %r: type must be str, int, float, bool, or JSONType"
                % (name,)
            )
        if default is None:
            return str
        if isinstance(default, bool):
            return bool
        if isinstance(default, int):
            return int
        if isinstance(default, float):
            return float
        if isinstance(default, str):
            return str
        raise ParameterError(
            "Parameter %r: cannot infer a type from default %r; pass type=JSONType"
            % (name, default)
        )

    def _convert_default(self, name, default):
        if default is None:
            return None
        if self.type is JSONType:
            value = default
            if isinstance(default, (bytes, bytearray)):
                default = default.decode("utf-8")
            if isinstance(default, str):
                try:
                    value = json.loads(default)
                except ValueError as exc:
                    raise ParameterError(
                        "Parameter %r: default is not valid JSON: %s" % (name, exc)
                    ) from None
            try:
                json.dumps(value)
            except TypeError as exc:
                raise ParameterError(
                    "Parameter %r: default is not JSON-serializable: %s"
                    % (name, exc)
                ) from None
            return value
        expected = self.type
        if expected is int and isinstance(default, bool):
            raise ParameterError(
                "Parameter %r: default %r is a bool, not an int" % (name, default)
            )
        if expected is float and isinstance(default, int) and not isinstance(
            default, bool
        ):
            return float(default)
        if not isinstance(default, expected):
            raise ParameterError(
                "Parameter %r: default %r does not match type %s"
                % (name, default, expected.__name__)
            )
        return default

    @property
    def has_default(self):
        return self.default is not None

    @property
    def type_name(self):
        if self.type is JSONType:
            return "JSON"
        return self.type.__name__

    # -- value coercion ----------------------------------------------------

    def coerce(self, raw):
        """Convert a CLI string into the parameter's Python type."""
        if self.type is JSONType:
            if not isinstance(raw, str):
                return raw
            try:
                return json.loads(raw)
            except ValueError as exc:
                raise ParameterError(
                    "Parameter --%s: invalid JSON %r: %s" % (self.name, raw, exc)
                ) from None
        if self.type is bool:
            return parse_bool(raw, self.name)
        if self.type is str:
            return raw if isinstance(raw, str) else str(raw)
        if isinstance(raw, self.type) and not (
            self.type is int and isinstance(raw, bool)
        ):
            return raw
        if not isinstance(raw, str):
            raise ParameterError(
                "Parameter --%s: expected %s, got %r"
                % (self.name, self.type_name, raw)
            )
        try:
            return self.type(raw.strip())
        except ValueError:
            raise ParameterError(
                "Parameter --%s: expected %s, got %r"
                % (self.name, self.type_name, raw)
            ) from None

    def resolve(self, raw=None, provided=False):
        """Resolve final value from an optional CLI value/default/required rule."""
        if provided:
            return self.coerce(raw)
        if self.default is not None:
            # Return a copy for mutable JSON defaults so steps cannot mutate
            # the class-level definition shared across runs in one process.
            if self.type is JSONType:
                return json.loads(json.dumps(self._default_value))
            return self._default_value
        if self.required:
            raise ParameterError("Parameter --%s is required" % (self.name,))
        return None

    # -- display -----------------------------------------------------------

    def format_help(self):
        line = "--%s %s" % (self.name, self.type_name.upper())
        if self.required and self.default is None:
            line += " (required)"
        elif self.show_default and self.default is not None:
            shown = (
                json.dumps(self._default_value)
                if self.type is JSONType
                else self._default_value
            )
            line += " [default: %s]" % (shown,)
        if self.help:
            line += "\n        " + self.help
        return line

    def __repr__(self):
        return "Parameter(name=%r, default=%r, type=%r)" % (
            self.name,
            self.default,
            self.type,
        )


def parse_parameter_values(parameters, raw_values):
    """Resolve a mapping of artifact-name -> Parameter from CLI-provided values.

    ``raw_values`` maps user-visible parameter names (or attribute names) to raw
    strings. Unknown names raise ParameterError.
    """
    by_cli = {p.name: (attr, p) for attr, p in parameters.items()}
    by_attr = dict(parameters)

    resolved = {}
    for key, raw in raw_values.items():
        if key in by_cli:
            attr, param = by_cli[key]
        elif key in by_attr:
            attr = key
            param = by_attr[key]
        else:
            raise ParameterError("Unknown parameter --%s" % (key,))
        if attr in resolved:
            raise ParameterError(
                "Parameter --%s specified more than once" % (param.name,)
            )
        resolved[attr] = param.resolve(raw, provided=True)

    for attr, param in parameters.items():
        if attr not in resolved:
            resolved[attr] = param.resolve(provided=False)
    return resolved
