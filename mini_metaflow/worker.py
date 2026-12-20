"""Task worker subprocess entry point.

Invoked by the parent runtime as::

    python -m mini_metaflow.worker --spec <spec.json> --result <result.json>

The worker imports the flow module without running its ``__main__`` block,
loads input artifacts from the datastore, executes one step, persists output
artifacts into the content-addressed blob store, and writes a JSON result.
"""

import argparse
import getpass
import importlib.util
import shutil
import sys
import tempfile
import traceback
from pathlib import Path

from .current import running_context
from .datastore import LocalDataStore, atomic_write_json, read_json
from .exceptions import CaughtException, MetaflowException
from .flowspec import Branch, Inputs


def _failed(error_type, message, tb_text):
    return {
        "status": "failed",
        "error": {"type": error_type, "message": message, "traceback": tb_text},
    }


def _load_flow_class(spec):
    flow_file = Path(spec["flow_file"]).resolve()
    parent = str(flow_file.parent)
    if parent not in sys.path:
        sys.path.insert(0, parent)
    module_name = "_mini_flow_%d" % abs(hash(str(flow_file)))
    module_spec = importlib.util.spec_from_file_location(module_name, str(flow_file))
    if module_spec is None or module_spec.loader is None:
        raise MetaflowException("Cannot load flow file: %s" % (flow_file,))
    module = importlib.util.module_from_spec(module_spec)
    sys.modules[module_name] = module
    module_spec.loader.exec_module(module)
    try:
        return getattr(module, spec["flow_class"])
    except AttributeError:
        raise MetaflowException(
            "Flow class %r not found in %s" % (spec["flow_class"], flow_file)
        ) from None


def _load_refs(store, flow_name, refs):
    values = {}
    shas = {}
    for name, meta in (refs or {}).items():
        sha = meta["sha"] if isinstance(meta, dict) else meta
        shas[name] = sha
        values[name] = store.get_artifact(flow_name, sha)
    return values, shas


def _persist_artifacts(store, flow_name, instance):
    captured = instance._capture_artifacts()
    artifacts_meta = {}
    for name, value in captured.items():
        try:
            meta = store.put_artifact(flow_name, value)
        except Exception as exc:  # pickle errors etc.
            return None, (
                "ArtifactSerializationError",
                "Could not serialize artifact %r: %s" % (name, exc),
                traceback.format_exc(),
            )
        artifacts_meta[name] = {"sha": meta["sha"], "size": meta["size"]}
    return artifacts_meta, None


def _failed_with_artifacts(store, flow_name, instance, error_type, message, tb_text):
    """Persist whatever artifacts exist on the instance (like Metaflow on failure)."""
    result = _failed(error_type, message, tb_text)
    if instance is not None:
        artifacts_meta, _ = _persist_artifacts(store, flow_name, instance)
        if artifacts_meta is not None:
            result["artifacts"] = artifacts_meta
    return result


def _execute(spec):
    store = LocalDataStore(spec["datastore_root"])
    flow_name = spec["flow_name"]
    parameters = dict(spec.get("parameters") or {})
    flow_cls = _load_flow_class(spec)

    foreach_stack = []
    for entry in spec.get("foreach_stack") or []:
        value = store.get_artifact(flow_name, entry["input_sha"])
        foreach_stack.append((entry["index"], entry["size"], value))

    is_join = bool(spec.get("is_join"))
    valid_steps = spec.get("valid_steps") or []

    if spec.get("mode") == "catch_fallback":
        loaded, _ = _load_refs(store, flow_name, spec.get("artifacts"))
        attrs = {k: v for k, v in loaded.items() if k not in parameters}
        instance = flow_cls._task_instance(
            parameters=parameters,
            artifacts=attrs,
            foreach_stack=foreach_stack,
            step_name=spec["step_name"],
            is_join=is_join,
            valid_steps=valid_steps,
        )
        if spec.get("print_exception"):
            print(
                "@catch caught an exception from step %s" % spec["step_name"],
                flush=True,
            )
            tb_text = (spec.get("error") or {}).get("traceback") or ""
            for line in tb_text.splitlines():
                print(">  " + line, flush=True)
        var = spec.get("catch_var")
        if var:
            err = spec.get("error") or {}
            object.__setattr__(
                instance,
                var,
                CaughtException(
                    err.get("type", "Exception"),
                    err.get("message", ""),
                    err.get("traceback", ""),
                ),
            )
        out_funcs = list(spec.get("catch_out_funcs") or [])
        transition = {
            "kind": "split" if len(out_funcs) > 1 else "linear",
            "targets": out_funcs,
        }
        artifacts_meta, err = _persist_artifacts(store, flow_name, instance)
        if err:
            return _failed(*err)
        return {
            "status": "success",
            "artifacts": artifacts_meta,
            "transition": transition,
            "foreach_items": None,
            "foreach_size": None,
            "caught": True,
        }

    # Normal step execution
    loaded, _ = _load_refs(store, flow_name, spec.get("artifacts"))
    attrs = {k: v for k, v in loaded.items() if k not in parameters}
    join_inputs_obj = None
    if spec.get("join_inputs") is not None:
        branches = []
        for item in spec["join_inputs"]:
            values, shas = _load_refs(store, flow_name, item.get("artifacts"))
            stack_tuples = []
            for entry in item.get("foreach_stack") or []:
                input_value = (
                    store.get_artifact(flow_name, entry["input_sha"])
                    if "input_sha" in entry
                    else None
                )
                stack_tuples.append(
                    (entry.get("index"), entry.get("size"), input_value)
                )
            branches.append(
                Branch(
                    item["step_name"],
                    values,
                    shas,
                    foreach_stack=stack_tuples,
                )
            )
        join_inputs_obj = Inputs(branches)

    instance = flow_cls._task_instance(
        parameters=parameters,
        artifacts=attrs,
        foreach_stack=foreach_stack,
        step_name=spec["step_name"],
        is_join=is_join,
        valid_steps=valid_steps,
    )
    step_func = getattr(instance, spec["step_name"], None)
    if not callable(step_func):
        return _failed(
            "MetaflowException",
            "Step %r is not callable on flow %s" % (spec["step_name"], flow_name),
            "",
        )

    tempdir = tempfile.mkdtemp(prefix="mini_metaflow_")
    ctx = dict(
        flow_name=flow_name,
        run_id=spec["run_id"],
        step_name=spec["step_name"],
        task_id=spec["task_id"],
        retry_count=spec.get("retry_count", 0),
        origin_run_id=spec.get("origin_run_id"),
        namespace="",
        username=getpass.getuser(),
        tempdir=tempdir,
    )
    try:
        with running_context(**ctx):
            try:
                if is_join:
                    step_func(join_inputs_obj)
                else:
                    step_func()
            except Exception as exc:
                tb_text = traceback.format_exc()
                print(tb_text, end="", file=sys.stderr, flush=True)
                return _failed_with_artifacts(
                    store, flow_name, instance, type(exc).__name__, str(exc), tb_text
                )
    finally:
        shutil.rmtree(tempdir, ignore_errors=True)

    # @catch sets its var artifact to None on a successful step.
    catch_var = spec.get("catch_var")
    if catch_var:
        object.__setattr__(instance, catch_var, None)

    transition = instance.__dict__.get("_mini_transition")
    is_end = bool(spec.get("is_end"))
    if not is_end and transition is None:
        return _failed_with_artifacts(
            store,
            flow_name,
            instance,
            "InvalidNextException",
            "Step %r finished without calling self.next()" % spec["step_name"],
            "",
        )

    foreach_items = None
    foreach_size = None
    if transition and transition.get("kind") == "foreach":
        var = transition.get("foreach")
        try:
            if not hasattr(instance, var):
                raise MetaflowException(
                    "Foreach artifact %r is not defined on self" % (var,)
                )
            seq = getattr(instance, var)
        except Exception as exc:
            return _failed_with_artifacts(
                store,
                flow_name,
                instance,
                type(exc).__name__,
                str(exc),
                traceback.format_exc(),
            )
        if isinstance(seq, (str, bytes, bytearray, dict)):
            return _failed_with_artifacts(
                store,
                flow_name,
                instance,
                "TypeError",
                "Foreach artifact %r must be a non-string iterable, got %s"
                % (var, type(seq).__name__),
                "",
            )
        try:
            items = list(seq)
        except TypeError:
            return _failed_with_artifacts(
                store,
                flow_name,
                instance,
                "TypeError",
                "Foreach artifact %r is not iterable (got %s)"
                % (var, type(seq).__name__),
                "",
            )
        if not items:
            return _failed_with_artifacts(
                store,
                flow_name,
                instance,
                "ValueError",
                "Foreach artifact %r is empty; cannot join zero tasks" % (var,),
                "",
            )
        foreach_items = []
        try:
            for idx, item in enumerate(items):
                meta = store.put_artifact(flow_name, item)
                foreach_items.append(
                    {"index": idx, "input_sha": meta["sha"]}
                )
        except Exception as exc:
            return _failed_with_artifacts(
                store,
                flow_name,
                instance,
                "ArtifactSerializationError",
                "Could not serialize foreach item %d of %r: %s"
                % (idx, var, exc),
                traceback.format_exc(),
            )
        foreach_size = len(items)

    artifacts_meta, err = _persist_artifacts(store, flow_name, instance)
    if err:
        return _failed(*err)
    return {
        "status": "success",
        "artifacts": artifacts_meta,
        "transition": transition,
        "foreach_items": foreach_items,
        "foreach_size": foreach_size,
        "caught": False,
    }


def run_worker(spec_path, result_path):
    try:
        spec = read_json(spec_path)
        result = _execute(spec)
    except BaseException as exc:
        tb_text = traceback.format_exc()
        print(tb_text, end="", file=sys.stderr, flush=True)
        result = _failed(type(exc).__name__, str(exc), tb_text)
    atomic_write_json(result_path, result)
    return 0 if result.get("status") == "success" else 1


def main(argv=None):
    parser = argparse.ArgumentParser(
        prog="python -m mini_metaflow.worker",
        description="mini_metaflow task worker",
    )
    parser.add_argument("--spec", required=True)
    parser.add_argument("--result", required=True)
    args = parser.parse_args(argv)
    return run_worker(args.spec, args.result)


if __name__ == "__main__":
    sys.exit(main())
