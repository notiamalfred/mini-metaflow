"""Shared helpers for integration and oracle tests."""

import json
import os
import pickle
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests" / "fixtures" / "flows"


def flow_path(flow):
    path = Path(flow)
    if path.is_file():
        return path.resolve()
    candidate = FIXTURES / flow
    if candidate.is_file():
        return candidate.resolve()
    raise FileNotFoundError("Flow fixture not found: %s" % (flow,))


def run_flow(flow, args=(), cwd=None, env=None, python=None, timeout=180):
    path = flow_path(flow)
    cmd = [python or sys.executable, str(path), *args]
    full_env = os.environ.copy()
    for key in list(full_env):
        if key.startswith("MINI_TEST_") or key in (
            "FAIL_B",
            "MINI_METAFLOW_DATASTORE_ROOT",
        ):
            full_env.pop(key)
    if env:
        full_env.update({str(k): str(v) for k, v in env.items()})
    return subprocess.run(
        cmd,
        cwd=str(cwd),
        env=full_env,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def flow_dir(cwd, flow_name):
    return Path(cwd) / ".metaflow" / flow_name


def read_json(path):
    return json.loads(Path(path).read_text(encoding="utf-8"))


def load_run(cwd, flow_name, run_id):
    return read_json(flow_dir(cwd, flow_name) / "runs" / str(run_id) / "run.json")


def task_json_path(cwd, flow_name, run_id, step, task_id):
    return (
        flow_dir(cwd, flow_name)
        / "runs"
        / str(run_id)
        / "steps"
        / step
        / "tasks"
        / (str(task_id) + ".json")
    )


def load_task(cwd, flow_name, run_id, step, task_id):
    return read_json(task_json_path(cwd, flow_name, run_id, step, task_id))


def list_tasks(cwd, flow_name, run_id, step=None):
    steps_dir = flow_dir(cwd, flow_name) / "runs" / str(run_id) / "steps"
    if not steps_dir.is_dir():
        return []
    steps = [step] if step else sorted(p.name for p in steps_dir.iterdir() if p.is_dir())
    result = []
    for step_name in steps:
        tasks_dir = steps_dir / step_name / "tasks"
        if not tasks_dir.is_dir():
            continue
        for path in sorted(tasks_dir.glob("*.json")):
            result.append(read_json(path))
    return result


def load_artifact(cwd, flow_name, task_meta, name):
    meta = task_meta["artifacts"][name]
    sha = meta["sha"] if isinstance(meta, dict) else meta
    blob = flow_dir(cwd, flow_name) / "blobs" / sha
    return pickle.loads(blob.read_bytes())


def task_value(cwd, flow_name, run_id, step, artifact, task_id=None):
    tasks = list_tasks(cwd, flow_name, run_id, step)
    if task_id is not None:
        tasks = [t for t in tasks if t["task_id"] == str(task_id)]
    assert tasks, "no tasks found for step %s" % step
    return load_artifact(cwd, flow_name, tasks[0], artifact)


def end_value(cwd, flow_name, run_id, artifact):
    run = load_run(cwd, flow_name, run_id)
    end_task_id = run.get("end_task_id")
    assert end_task_id, "run has no end_task_id"
    meta = load_task(cwd, flow_name, run_id, "end", end_task_id)
    return load_artifact(cwd, flow_name, meta, artifact)
