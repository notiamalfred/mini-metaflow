"""Differential harness: run a scenario under both engines and compare probes."""

import json
import os
import subprocess
import sys
from pathlib import Path

from helpers import flow_path

PROBE = Path(__file__).resolve().with_name("probe.py")


def _clean_env():
    env = os.environ.copy()
    for key in list(env):
        if key.startswith("MINI_TEST_") or key in (
            "FAIL_B",
            "MINI_METAFLOW_DATASTORE_ROOT",
            "PYTHONPATH",
        ):
            env.pop(key)
    return env


def run_engine(py, engine, flow, steps, probe_config, scenario_dir):
    """Run CLI steps then the probe script; return {'logs': [...], 'probe': {...}}."""
    scenario_dir = Path(scenario_dir)
    scenario_dir.mkdir(parents=True, exist_ok=True)
    logs = []
    for args, env_extra in steps:
        env = _clean_env()
        if env_extra:
            env.update(
                {
                    str(k): str(v).replace("{DIR}", str(scenario_dir))
                    for k, v in env_extra.items()
                }
            )
        proc = subprocess.run(
            [py, str(flow_path(flow)), *args],
            cwd=str(scenario_dir),
            env=env,
            capture_output=True,
            text=True,
            timeout=180,
        )
        logs.append(
            {
                "engine": engine,
                "args": list(args),
                "returncode": proc.returncode,
                "stdout": proc.stdout,
                "stderr": proc.stderr,
            }
        )
    config_path = scenario_dir / "probe_config.json"
    config_path.write_text(json.dumps(probe_config), encoding="utf-8")
    proc = subprocess.run(
        [py, str(PROBE), str(config_path)],
        cwd=str(scenario_dir),
        env=_clean_env(),
        capture_output=True,
        text=True,
        timeout=120,
    )
    if proc.returncode != 0:
        raise AssertionError(
            "probe failed under %s (rc=%s)\nSTDOUT:\n%s\nSTDERR:\n%s"
            % (engine, proc.returncode, proc.stdout, proc.stderr)
        )
    try:
        probe = json.loads(proc.stdout)
    except ValueError as exc:
        raise AssertionError(
            "probe output was not JSON under %s: %s\n%s"
            % (engine, exc, proc.stdout)
        )
    return {"logs": logs, "probe": probe}


def normalize_probe(probe):
    data = dict(probe)
    data.pop("engine", None)
    return _normalize(data)


def _normalize(obj):
    if isinstance(obj, dict):
        if "__python_type__" in obj:
            if obj["__python_type__"] in (
                "CaughtException",
                "MetaflowExceptionWrapper",
            ):
                return {
                    "__exception_wrapper__": True,
                    "truthy": obj.get("truthy"),
                    "str_nonempty": obj.get("str_nonempty"),
                }
            return dict(obj)
        return {k: _normalize(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_normalize(v) for v in obj]
    return obj


def outcomes(result):
    return ["success" if log["returncode"] == 0 else "failure" for log in result["logs"]]


def run_parity(tmp_path, oracle_python, flow, steps, probe_config, compare_logs=None):
    """Run both engines and assert normalized probes (and CLI outcomes) match."""
    mini_dir = tmp_path / "mini"
    oracle_dir = tmp_path / "oracle"
    mini = run_engine(sys.executable, "mini", flow, steps, probe_config, mini_dir)
    oracle = run_engine(oracle_python, "oracle", flow, steps, probe_config, oracle_dir)
    assert outcomes(mini) == outcomes(oracle), (
        "CLI outcome mismatch\nmini: %r\noracle: %r\nmini logs: %s\noracle logs: %s"
        % (outcomes(mini), outcomes(oracle), mini["logs"], oracle["logs"])
    )
    mini_norm = normalize_probe(mini["probe"])
    oracle_norm = normalize_probe(oracle["probe"])
    assert mini_norm == oracle_norm, (
        "Probe mismatch for %s\n--- mini ---\n%s\n--- oracle ---\n%s\n--- mini logs ---\n%s\n--- oracle logs ---\n%s"
        % (
            flow,
            json.dumps(mini_norm, indent=2, sort_keys=True),
            json.dumps(oracle_norm, indent=2, sort_keys=True),
            mini["logs"],
            oracle["logs"],
        )
    )
    if compare_logs is not None:
        compare_logs(mini, oracle, mini_dir, oracle_dir)
    return mini, oracle, mini_norm
