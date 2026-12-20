"""Command-line interface invoked by FlowSpec() when a flow script runs."""

import pickle
import sys
from pathlib import Path

from . import __version__
from .datastore import LocalDataStore
from .exceptions import (
    CommandException,
    DataStoreError,
    MetaflowException,
    MetaflowNotFound,
    ParameterError,
)
from .graph import FlowGraph
from .parameters import parse_parameter_values
from .runtime import LocalRuntime


def _usage(prog, flow_cls):
    lines = [
        "Usage: python %s COMMAND [options]" % prog,
        "",
        "Commands:",
        "  run      Run the flow locally",
        "  resume   Resume a previous run (default: latest run)",
        "  show     Show the flow structure",
        "  check    Validate the flow",
        "  dump     Dump artifacts of a run/step/task",
        "  help     Show this message",
        "",
        "Flow: %s (steps: %s)"
        % (flow_cls.__name__, ", ".join(getattr(flow_cls, "_step_names", []))),
    ]
    return "\n".join(lines)


def _run_help(prog, flow_cls):
    lines = [
        "Usage: python %s run [--max-workers N] [--<parameter> value ...]" % prog,
        "",
        "Run the flow locally.",
        "",
        "Options:",
        "  --max-workers N   Maximum number of concurrent task subprocesses",
        "  --help            Show this message and exit",
        "",
        "Parameters (%s):" % flow_cls.__name__,
    ]
    params = getattr(flow_cls, "_parameters_dict", {})
    if not params:
        lines.append("  (none)")
    else:
        for attr in sorted(params):
            param = params[attr]
            entry = "  --%s %s" % (param.name, param.type_name.upper())
            if param.required and param.default is None:
                entry += " (required)"
            elif param.show_default and param.default is not None:
                shown = (
                    __import__("json").dumps(param._default_value)
                    if param.type_name == "JSON"
                    else param._default_value
                )
                entry += " [default: %s]" % (shown,)
            if attr != param.name:
                entry += "  (artifact: %s)" % (attr,)
            lines.append(entry)
            if param.help:
                lines.append("        " + param.help)
    return "\n".join(lines)


def _resume_help(prog):
    return "\n".join(
        [
            "Usage: python %s resume [--origin-run-id RUN_ID] [--max-workers N]"
            % prog,
            "",
            "Resume execution of a previous run of this flow. Creates a new run",
            "that reuses successful tasks and re-executes failed/unfinished work.",
            "By default the latest run of the flow is used as the origin.",
            "",
            "Options:",
            "  --origin-run-id RUN_ID   Run to resume (default: latest run)",
            "  --max-workers N          Maximum number of concurrent task subprocesses",
            "  --help                   Show this message and exit",
        ]
    )


def _dump_help(prog):
    return "\n".join(
        [
            "Usage: python %s dump RUN_ID/STEP_NAME[/TASK_ID] [options]" % prog,
            "",
            "Dump artifacts of a task or all tasks in a step.",
            "",
            "Options:",
            "  --include NAME[,NAME...]   Only show these artifact names",
            "  --max-value-size N         Truncate displayed values to N characters",
            "                             (default 1000; 0 shows keys only)",
            "  --file PATH                Serialize artifacts with pickle to PATH",
            "  --help                     Show this message and exit",
        ]
    )


def _cmd_help(flow_cls, rest, prog):
    if rest:
        sub = rest[0]
        if sub == "run":
            print(_run_help(prog, flow_cls))
            return 0
        if sub == "resume":
            print(_resume_help(prog))
            return 0
        if sub == "dump":
            print(_dump_help(prog))
            return 0
        if sub in ("show", "check"):
            print("Usage: python %s %s" % (prog, sub))
            return 0
    print(_usage(prog, flow_cls))
    return 0


def _flag_key_and_value(tok):
    body = tok[2:]
    if "=" in body:
        key, value = body.split("=", 1)
        return key, value, True
    return body, None, False


def _consume_value(rest, index, flag_name):
    index += 1
    if index >= len(rest):
        raise CommandException("%s requires a value" % flag_name)
    return rest[index], index


def _parse_run_args(rest, flow_cls, prog):
    params = getattr(flow_cls, "_parameters_dict", {})
    by_flag = {}
    for attr, param in params.items():
        by_flag[param.name] = param
        by_flag.setdefault(attr, param)
    raw_values = {}
    max_workers = None
    i = 0
    while i < len(rest):
        tok = rest[i]
        if tok in ("--help", "-h"):
            return None
        if tok == "--max-workers" or tok.startswith("--max-workers="):
            if "=" in tok:
                val = tok.split("=", 1)[1]
            else:
                val, i = _consume_value(rest, i, "--max-workers")
            try:
                max_workers = int(val)
            except ValueError:
                raise CommandException(
                    "--max-workers expects an integer, got %r" % (val,)
                ) from None
            if max_workers < 1:
                raise CommandException("--max-workers must be >= 1")
            i += 1
            continue
        if tok.startswith("--") and tok != "--":
            key, val, has_val = _flag_key_and_value(tok)
            if key not in by_flag:
                raise CommandException("Unknown option or parameter --%s" % (key,))
            param = by_flag[key]
            if not has_val:
                i += 1
                if i >= len(rest):
                    raise CommandException(
                        "Parameter --%s requires a value" % (param.name,)
                    )
                val = rest[i]
                if val == "--" or val in ("--help", "-h"):
                    raise CommandException(
                        "Parameter --%s requires a value" % (param.name,)
                    )
            if param.name in raw_values:
                raise ParameterError(
                    "Parameter --%s specified more than once" % (param.name,)
                )
            raw_values[param.name] = val
            i += 1
            continue
        raise CommandException("Unexpected argument %r" % (tok,))
    return raw_values, max_workers


def _cmd_run(flow_cls, rest, prog):
    parsed = _parse_run_args(rest, flow_cls, prog)
    if parsed is None:
        print(_run_help(prog, flow_cls))
        return 0
    raw_values, max_workers = parsed
    resolved = parse_parameter_values(
        getattr(flow_cls, "_parameters_dict", {}), raw_values
    )
    graph = FlowGraph(flow_cls)
    graph.assert_valid()
    runtime = LocalRuntime(flow_cls, graph=graph, max_workers=max_workers)
    outcome = runtime.run(parameters=resolved)
    return 0 if outcome["status"] == "successful" else 1


def _cmd_resume(flow_cls, rest, prog):
    origin_run_id = None
    max_workers = None
    i = 0
    while i < len(rest):
        tok = rest[i]
        if tok in ("--help", "-h"):
            print(_resume_help(prog))
            return 0
        if tok == "--origin-run-id" or tok.startswith("--origin-run-id="):
            if "=" in tok:
                origin_run_id = tok.split("=", 1)[1]
            else:
                origin_run_id, i = _consume_value(rest, i, "--origin-run-id")
            i += 1
            continue
        if tok == "--max-workers" or tok.startswith("--max-workers="):
            if "=" in tok:
                val = tok.split("=", 1)[1]
            else:
                val, i = _consume_value(rest, i, "--max-workers")
            try:
                max_workers = int(val)
            except ValueError:
                raise CommandException(
                    "--max-workers expects an integer, got %r" % (val,)
                ) from None
            if max_workers < 1:
                raise CommandException("--max-workers must be >= 1")
            i += 1
            continue
        raise CommandException("Unexpected argument %r for resume" % (tok,))
    graph = FlowGraph(flow_cls)
    graph.assert_valid()
    runtime = LocalRuntime(flow_cls, graph=graph, max_workers=max_workers)
    outcome = runtime.resume(origin_run_id=origin_run_id)
    return 0 if outcome["status"] == "successful" else 1


def _cmd_show(flow_cls, rest, prog):
    if rest and rest[0] in ("--help", "-h"):
        print("Usage: python %s show" % prog)
        return 0
    if rest:
        raise CommandException("Unexpected argument %r for show" % (rest[0],))
    graph = FlowGraph(flow_cls)
    errors = graph.validate()
    if errors:
        print("Flow validation failed:", file=sys.stderr)
        for error in errors:
            print("  - " + error, file=sys.stderr)
        return 1
    print(graph.show_text(), end="")
    return 0


def _cmd_check(flow_cls, rest, prog):
    if rest and rest[0] in ("--help", "-h"):
        print("Usage: python %s check" % prog)
        return 0
    if rest:
        raise CommandException("Unexpected argument %r for check" % (rest[0],))
    graph = FlowGraph(flow_cls)
    errors = graph.validate()
    if errors:
        print("Flow validation failed for %s:" % graph.flow_name)
        for error in errors:
            print("  - " + error)
        return 1
    print("Flow %s is valid." % graph.flow_name)
    return 0


def _cmd_dump(flow_cls, rest, prog):
    include = None
    max_value_size = 1000
    file_path = None
    positionals = []
    i = 0
    while i < len(rest):
        tok = rest[i]
        if tok in ("--help", "-h"):
            print(_dump_help(prog))
            return 0
        if tok == "--include" or tok.startswith("--include="):
            if "=" in tok:
                val = tok.split("=", 1)[1]
            else:
                val, i = _consume_value(rest, i, "--include")
            include = {part.strip() for part in val.split(",") if part.strip()}
            i += 1
            continue
        if tok == "--max-value-size" or tok.startswith("--max-value-size="):
            if "=" in tok:
                val = tok.split("=", 1)[1]
            else:
                val, i = _consume_value(rest, i, "--max-value-size")
            try:
                max_value_size = int(val)
            except ValueError:
                raise CommandException(
                    "--max-value-size expects an integer, got %r" % (val,)
                ) from None
            if max_value_size < 0:
                raise CommandException("--max-value-size must be >= 0")
            i += 1
            continue
        if tok == "--file" or tok.startswith("--file="):
            if "=" in tok:
                file_path = tok.split("=", 1)[1]
            else:
                file_path, i = _consume_value(rest, i, "--file")
            i += 1
            continue
        if tok.startswith("--"):
            raise CommandException("Unknown option %s for dump" % (tok,))
        positionals.append(tok)
        i += 1
    if len(positionals) != 1:
        raise CommandException(
            "dump requires exactly one input path: RUN_ID/STEP_NAME[/TASK_ID]"
        )
    parts = [p for p in positionals[0].strip("/").split("/") if p]
    if len(parts) not in (2, 3):
        raise CommandException(
            "input path should be RUN_ID/STEP_NAME or RUN_ID/STEP_NAME/TASK_ID"
        )
    run_id, step_name = parts[0], parts[1]
    task_id = parts[2] if len(parts) == 3 else None
    flow_name = flow_cls.__name__
    store = LocalDataStore()
    store.load_run(flow_name, run_id)
    if task_id:
        tasks = [store.load_task(flow_name, run_id, step_name, task_id)]
    else:
        task_ids = store.list_task_ids(flow_name, run_id, step_name)
        if not task_ids:
            raise CommandException(
                "No tasks found for run %s step %s" % (run_id, step_name)
            )
        tasks = [
            store.load_task(flow_name, run_id, step_name, tid) for tid in task_ids
        ]

    file_payload = {}
    for task in tasks:
        tid = task.get("task_id")
        print(
            "Dumping output of run_id=%s step=%s task_id=%s"
            % (run_id, task.get("step_name", step_name), tid)
        )
        artifacts = task.get("artifacts") or {}
        task_values = {}
        for name in sorted(artifacts):
            if include is not None and name not in include:
                continue
            meta = artifacts[name]
            sha = meta["sha"] if isinstance(meta, dict) else meta
            value = store.get_artifact(flow_name, sha)
            task_values[name] = value
            if max_value_size == 0:
                print(name)
            else:
                shown = repr(value)
                if len(shown) > max_value_size:
                    shown = (
                        shown[:max_value_size]
                        + "... (%d more chars)" % (len(shown) - max_value_size)
                    )
                print("%s: %s" % (name, shown))
        if file_path is not None:
            file_payload[tid] = task_values

    if file_path is not None:
        payload = file_payload
        if len(tasks) == 1:
            payload = next(iter(file_payload.values()))
        try:
            with open(file_path, "wb") as handle:
                pickle.dump(payload, handle, protocol=pickle.HIGHEST_PROTOCOL)
        except OSError as exc:
            raise CommandException("Cannot write %s: %s" % (file_path, exc)) from None
    return 0


def main(flow_cls, argv=None, prog=None):
    if argv is None:
        argv = sys.argv[1:]
    if prog is None:
        prog = Path(sys.argv[0]).name if sys.argv and sys.argv[0] else "flow.py"
    if not argv:
        print(_usage(prog, flow_cls))
        return 0
    cmd, rest = argv[0], list(argv[1:])
    handlers = {
        "run": _cmd_run,
        "resume": _cmd_resume,
        "show": _cmd_show,
        "check": _cmd_check,
        "dump": _cmd_dump,
        "help": _cmd_help,
    }
    try:
        if cmd in ("-h", "--help", "version", "--version"):
            if cmd in ("version", "--version"):
                print("mini_metaflow %s" % __version__)
                return 0
            print(_usage(prog, flow_cls))
            return 0
        if cmd not in handlers:
            raise CommandException(
                "Unknown command %r. Available commands: run, resume, show, "
                "check, dump, help" % (cmd,)
            )
        return handlers[cmd](flow_cls, rest, prog)
    except (MetaflowException, ParameterError, DataStoreError) as exc:
        print("Error: %s" % exc, file=sys.stderr)
        return 1
