"""Exception and wrapper types for mini_metaflow."""


class MetaflowException(Exception):
    """Base class for all mini_metaflow errors."""


class FlowValidationError(MetaflowException):
    """Raised when a flow graph fails static validation."""


class InvalidNextException(MetaflowException):
    """Raised when ``self.next()`` is used incorrectly at runtime."""


class ParameterError(MetaflowException):
    """Raised when a Parameter definition or CLI value is invalid."""


class CommandException(MetaflowException):
    """Raised for invalid CLI usage."""


class DataStoreError(MetaflowException):
    """Raised for invalid datastore access or corrupt metadata."""


class MetaflowNotFound(MetaflowException):
    """Raised when a requested flow, run, step, task, or artifact is missing."""


class UnhandledInMergeArtifactsException(MetaflowException):
    """Raised when ``merge_artifacts`` detects conflicting values."""

    def __init__(self, message, conflict_names=None):
        super().__init__(message)
        self.conflict_names = list(conflict_names or [])


class MissingInMergeArtifactsException(MetaflowException):
    """Raised when artifacts requested via ``include=`` are missing."""

    def __init__(self, message, missing_names=None):
        super().__init__(message)
        self.missing_names = list(missing_names or [])


class CaughtException:
    """Picklable snapshot of an exception caught by ``@catch``.

    Stored in the ``var`` artifact so downstream steps can tell that a step
    failed without needing to unpickle a live exception object.
    """

    def __init__(self, type_name, message, traceback_text=""):
        self.type_name = type_name
        self.message = message
        self.traceback_text = traceback_text

    @classmethod
    def from_exception(cls, exc, traceback_text=""):
        return cls(type(exc).__name__, str(exc), traceback_text)

    def __str__(self):
        return "%s: %s" % (self.type_name, self.message)

    def __repr__(self):
        return "CaughtException(%r, %r)" % (self.type_name, self.message)

    def __eq__(self, other):
        if not isinstance(other, CaughtException):
            return NotImplemented
        return (
            self.type_name == other.type_name
            and self.message == other.message
            and self.traceback_text == other.traceback_text
        )
