"""Client-API probe used by the differential oracle tests.

Runs under either engine's Python: imports mini_metaflow when available, else
real metaflow. Reads a JSON config path from argv[1] and prints normalized JSON.
"""

import json
import sys

try:
    from mini_metaflow import DataArtifact, Flow, Metaflow, Run, Step, Task

    ENGINE = "mini"
except ImportError:  # pragma: no cover - only when run by the oracle venv
    from metaflow import DataArtifact, Flow, Metaflow, Run, Step, Task

    ENGINE = "oracle"


def normalize_value(value):
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            return repr(value)
        return value
    if isinstance(value, (list, tuple)):
        return [normalize_value(v) for v in value]
    if isinstance(value, dict):
        return {
            str(k): normalize_value(v)
            for k, v in sorted(value.items(), key=lambda item: str(item[0]))
        }
    return {
        "__python_type__": type(value).__name__,
        "truthy": bool(value),
        "str_nonempty": bool(str(value)),
    }


def origin_is_set(run):
    origin = getattr(run, "origin_pathspec", None)
    return bool(origin) and not str(origin).endswith("/None")


def summarize_run_meta(run):
    if run is None:
        return None
    return {
        "successful": run.successful,
        "finished": run.finished,
        "has_created_at": getattr(run, "created_at", None) is not None,
        "has_finished_at": getattr(run, "finished_at", None) is not None,
        "has_end_task": getattr(run, "end_task", None) is not None,
        "has_origin_pathspec": origin_is_set(run),
    }


def error_name(fn):
    try:
        fn()
    except Exception as exc:
        return type(exc).__name__
    return "NO_ERROR"


def select_run(flow, selector):
    if selector == "latest":
        return flow.latest_run
    if selector == "latest_successful":
        return flow.latest_successful_run
    if selector.startswith("index:"):
        idx = int(selector.split(":", 1)[1])
        return list(flow.runs())[idx]
    raise ValueError("Unknown run selector %r" % (selector,))


def summarize_run(run, queries):
    if run is None:
        return None
    run_prefix = run.pathspec

    def norm_path(path):
        if path is None:
            return None
        return str(path).replace(run_prefix, "Flow/<RUN>")

    steps = list(run.steps())
    info = {
        "successful": run.successful,
        "finished": run.finished,
        "has_created_at": run.created_at is not None,
        "has_finished_at": run.finished_at is not None,
        "has_end_task": run.end_task is not None,
        "has_origin_pathspec": origin_is_set(run),
        "parent_pathspec": norm_path(run.parent.pathspec) if run.parent is not None else None,
        "step_names_sorted": sorted(s.id for s in steps),
        "steps": {},
    }
    for step_id, cfg in (queries or {}).items():
        try:
            step = run[step_id]
        except Exception as exc:
            info["steps"][step_id] = {"error": type(exc).__name__}
            continue
        tasks = list(step.tasks())
        step_info = {
            "n_tasks": len(tasks),
            "finished_at_present": step.finished_at is not None,
            "all_successful": all(t.successful for t in tasks),
            "all_finished": all(t.finished for t in tasks),
            "parent_pathspec": norm_path(step.parent.pathspec),
            "tasks": [],
        }
        task_infos = []
        for task in tasks:
            task_info = {
                "successful": task.successful,
                "finished": task.finished,
                "has_exception": task.exception is not None,
                "has_created_at": task.created_at is not None,
                "has_finished_at": task.finished_at is not None,
                "parent_pathspec": norm_path(task.parent.pathspec),
            }
            if cfg.get("artifact_names"):
                task_info["artifact_names"] = sorted(
                    a.pathspec.rsplit("/", 1)[-1] for a in task.artifacts
                )
            values = {}
            for artifact_name in cfg.get("artifacts", []):
                try:
                    value = getattr(task.data, artifact_name)
                    values[artifact_name] = normalize_value(value)
                except Exception as exc:
                    values[artifact_name] = {"__missing__": type(exc).__name__}
            if values:
                task_info["artifacts"] = values
            task_infos.append(task_info)
        if cfg.get("sort_tasks"):
            task_infos.sort(
                key=lambda ti: json.dumps(
                    ti.get("artifacts", {}), sort_keys=True, default=str
                )
            )
        step_info["tasks"] = task_infos
        info["steps"][step_id] = step_info
    return info


def main(argv):
    config = json.loads(open(argv[1], encoding="utf-8").read())
    result = {"engine": ENGINE}

    if config.get("flows_list"):
        try:
            flows = Metaflow().flows
            if callable(flows):
                flows = flows()
            result["flows"] = sorted(f.pathspec for f in flows)
        except Exception as exc:
            result["flows"] = {"error": type(exc).__name__}

    if config.get("missing_flow"):
        name = config["missing_flow"]
        result["missing_flow_error"] = error_name(lambda: Flow(name))

    flow_name = config.get("flow")
    if not flow_name:
        print(json.dumps(result))
        return 0

    try:
        flow = Flow(flow_name)
    except Exception as exc:
        result["flow_exists"] = False
        result["flow_error"] = type(exc).__name__
        print(json.dumps(result))
        return 0
    result["flow_exists"] = True
    result["flow_parent_is_none"] = flow.parent is None

    if config.get("runs_overview"):
        runs = list(flow.runs())
        result["runs_overview"] = {
            "count": len(runs),
            "statuses_newest_first": [
                {
                    "successful": r.successful,
                    "finished": r.finished,
                    "has_origin_pathspec": origin_is_set(r),
                }
                for r in runs
            ],
        }
        result["latest_run"] = summarize_run_meta(flow.latest_run)
        result["latest_successful_run"] = summarize_run_meta(
            flow.latest_successful_run
        )

    run = None
    if config.get("run"):
        run = select_run(flow, config["run"])
        result["run"] = summarize_run(run, config.get("queries"))

    if config.get("lookup_errors") and run is not None:
        steps = list(run.steps())
        step = run[steps[0].id]
        tasks = list(step.tasks())
        task = tasks[0]
        result["lookup_errors"] = {
            "flow_bad_run": error_name(lambda: flow["9999999999999999"]),
            "run_bad_step": error_name(lambda: run["definitely_no_step"]),
            "step_bad_task": error_name(lambda: step["9999999999999999"]),
            "task_bad_artifact": error_name(lambda: task["definitely_no_artifact"]),
            "missing_run_ctor": error_name(
                lambda: Run(flow.pathspec + "/9999999999999999")
            ),
            "missing_step_ctor": error_name(
                lambda: Step(run.pathspec + "/definitely_no_step")
            ),
            "missing_task_ctor": error_name(
                lambda: Task(step.pathspec + "/9999999999999999")
            ),
            "missing_artifact_ctor": error_name(
                lambda: DataArtifact(task.pathspec + "/definitely_no_artifact")
            ),
        }

    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
