import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
from parity import run_parity  # noqa: E402

pytestmark = pytest.mark.oracle


def q(**kwargs):
    return kwargs


def test_linear_parity(tmp_path, oracle_python):
    steps = [(["run"], None)]
    config = {
        "flows_list": True,
        "flow": "LinearFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name", "x"], artifact_names=True),
            "middle": q(artifacts=["name", "x", "y"], artifact_names=True),
            "end": q(artifacts=["name", "x", "y", "z"], artifact_names=True),
        },
    }
    run_parity(tmp_path, oracle_python, "linear_flow.py", steps, config)


def test_params_parity(tmp_path, oracle_python):
    steps = [
        (
            [
                "run",
                "--req",
                "4",
                "--alpha",
                "0.5",
                "--count",
                "2",
                "--label",
                "hi",
                "--gdp",
                '{"US": 1, "FR": 2}',
            ],
            None,
        ),
        (["run"], None),  # missing required --req -> CLI failure in both
    ]
    config = {
        "flow": "ParamsFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(
                artifacts=[
                    "name",
                    "alpha",
                    "count",
                    "label",
                    "gdp",
                    "req",
                    "summary",
                ],
                artifact_names=True,
            ),
            "end": q(artifacts=["done", "summary"], artifact_names=True),
        },
    }
    mini, oracle, _ = run_parity(
        tmp_path, oracle_python, "params_flow.py", steps, config
    )
    assert len(mini["logs"]) == 2 and len(oracle["logs"]) == 2


def test_branch_parity(tmp_path, oracle_python):
    steps = [(["run", "--max-workers", "2"], None)]
    config = {
        "flow": "BranchFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name", "x", "shared"], artifact_names=True),
            "a": q(artifacts=["name", "x", "shared", "a_only"], artifact_names=True),
            "b": q(artifacts=["name", "x", "shared", "b_only"], artifact_names=True),
            "join": q(
                artifacts=["a_x", "b_x", "total", "shared", "a_only", "b_only"],
                artifact_names=True,
            ),
            "end": q(artifacts=["result"], artifact_names=True),
        },
    }
    run_parity(tmp_path, oracle_python, "branch_flow.py", steps, config)


def test_foreach_parity(tmp_path, oracle_python):
    steps = [(["run", "--max-workers", "3"], None)]
    config = {
        "flow": "ForeachFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name", "items"], artifact_names=True),
            "process": q(
                artifacts=["processed", "items", "name"],
                artifact_names=True,
                sort_tasks=True,
            ),
            "join": q(artifacts=["name", "results"], artifact_names=True),
            "end": q(artifacts=["name", "results", "result"], artifact_names=True),
        },
    }
    run_parity(tmp_path, oracle_python, "foreach_flow.py", steps, config)


def test_nested_foreach_parity(tmp_path, oracle_python):
    steps = [(["run", "--max-workers", "3"], None)]
    config = {
        "flow": "NestedForeachFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name", "outer"], artifact_names=True),
            "outer_step": q(
                artifacts=["name", "outer", "inner"],
                artifact_names=True,
                sort_tasks=True,
            ),
            "inner_step": q(
                artifacts=["value", "outer_input", "depth", "name"],
                artifact_names=True,
                sort_tasks=True,
            ),
            "inner_join": q(artifacts=["inner_info"], artifact_names=True, sort_tasks=True),
            "outer_join": q(artifacts=["matrix"], artifact_names=True, sort_tasks=True),
            "end": q(artifacts=["result"], artifact_names=True),
        },
    }
    run_parity(tmp_path, oracle_python, "nested_flow.py", steps, config)


@pytest.mark.parametrize("choice", ["head", "tails"])
def test_switch_parity(tmp_path, oracle_python, choice):
    steps = [(["run", "--choice", choice], None)]
    config = {
        "flow": "SwitchFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name", "choice"], artifact_names=True),
            choice: q(artifacts=["path"], artifact_names=True),
            "end": q(artifacts=["result"], artifact_names=True),
        },
    }
    run_parity(tmp_path, oracle_python, "switch_flow.py", steps, config)


def test_merge_include_parity(tmp_path, oracle_python):
    steps = [(["run", "--max-workers", "2"], None)]
    config = {
        "flow": "MergeIncludeFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "join": q(artifact_names=True),
            "end": q(artifacts=["result"], artifact_names=True),
        },
    }
    run_parity(tmp_path, oracle_python, "merge_include_flow.py", steps, config)


def test_merge_conflict_parity(tmp_path, oracle_python):
    steps = [(["run", "--max-workers", "2"], None)]
    config = {
        "flow": "MergeConflictFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name", "x"], artifact_names=True),
            "a": q(artifacts=["name", "x"], artifact_names=True),
            "b": q(artifacts=["name", "x"], artifact_names=True),
            "join": q(),
        },
    }
    run_parity(tmp_path, oracle_python, "merge_conflict_flow.py", steps, config)


def test_failing_flow_parity(tmp_path, oracle_python):
    steps = [(["run", "--max-workers", "2"], {"FAIL_B": "1"})]
    config = {
        "flow": "FailingFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name"], artifact_names=True),
            "a": q(artifacts=["name", "x"], artifact_names=True),
            "b": q(artifacts=["name"], artifact_names=True),
        },
    }
    run_parity(tmp_path, oracle_python, "failing_flow.py", steps, config)


def test_resume_parity(tmp_path, oracle_python):
    steps = [
        (["run", "--max-workers", "1"], {"FAIL_B": "1", "MINI_TEST_MARKER": "{DIR}/m.txt"}),
        (["resume"], {"FAIL_B": "0", "MINI_TEST_MARKER": "{DIR}/m.txt"}),
    ]
    config = {
        "flow": "FailingFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifact_names=True),
            "a": q(artifact_names=True),
            "b": q(artifacts=["name", "x"], artifact_names=True),
            "join": q(artifacts=["name", "total"], artifact_names=True),
            "end": q(artifacts=["result"], artifact_names=True),
        },
    }

    def check_markers(mini, oracle, mini_dir, oracle_dir):
        assert (mini_dir / "m.txt").read_text().splitlines() == ["a"]
        assert (oracle_dir / "m.txt").read_text().splitlines() == ["a"]

    run_parity(
        tmp_path, oracle_python, "failing_flow.py", steps, config, compare_logs=check_markers
    )


def test_retry_parity(tmp_path, oracle_python):
    steps = [
        (["run"], {"MINI_TEST_COUNTER": "{DIR}/counter.txt"}),
    ]
    config = {
        "flow": "RetryFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name", "attempts_seen"], artifact_names=True),
            "end": q(artifacts=["result"], artifact_names=True),
        },
    }

    def check_counter(mini, oracle, mini_dir, oracle_dir):
        assert len((mini_dir / "counter.txt").read_text().splitlines()) == 2
        assert len((oracle_dir / "counter.txt").read_text().splitlines()) == 2

    run_parity(
        tmp_path, oracle_python, "retry_flow.py", steps, config, compare_logs=check_counter
    )


def test_retry_exhausted_parity(tmp_path, oracle_python):
    steps = [(["run"], {"MINI_TEST_COUNTER": "{DIR}/counter.txt"})]
    config = {
        "flow": "RetryFailFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {"start": q(artifacts=["name"], artifact_names=True)},
    }

    def check_counter(mini, oracle, mini_dir, oracle_dir):
        assert len((mini_dir / "counter.txt").read_text().splitlines()) == 2
        assert len((oracle_dir / "counter.txt").read_text().splitlines()) == 2

    run_parity(
        tmp_path,
        oracle_python,
        "retry_fail_flow.py",
        steps,
        config,
        compare_logs=check_counter,
    )


@pytest.mark.parametrize("should_fail", ["yes", "no"])
def test_catch_parity(tmp_path, oracle_python, should_fail):
    steps = [(["run", "--should_fail", should_fail], None)]
    config = {
        "flow": "CatchFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name", "err", "should_fail"], artifact_names=True),
            "end": q(artifacts=["result", "err"], artifact_names=True),
        },
    }
    run_parity(tmp_path, oracle_python, "catch_flow.py", steps, config)


def test_retry_catch_parity(tmp_path, oracle_python):
    steps = [(["run"], {"MINI_TEST_COUNTER": "{DIR}/counter.txt"})]
    config = {
        "flow": "RetryCatchFlow",
        "runs_overview": True,
        "run": "latest",
        "queries": {
            "start": q(artifacts=["name", "err"], artifact_names=True),
            "end": q(artifacts=["result"], artifact_names=True),
        },
    }

    def check_counter(mini, oracle, mini_dir, oracle_dir):
        assert len((mini_dir / "counter.txt").read_text().splitlines()) == 2
        assert len((oracle_dir / "counter.txt").read_text().splitlines()) == 2

    run_parity(
        tmp_path,
        oracle_python,
        "retry_catch_fail_flow.py",
        steps,
        config,
        compare_logs=check_counter,
    )


def test_client_lookup_errors_parity(tmp_path, oracle_python):
    steps = [(["run"], None)]
    config = {
        "flows_list": True,
        "missing_flow": "NoSuchFlow",
        "flow": "LinearFlow",
        "runs_overview": True,
        "run": "latest",
        "lookup_errors": True,
        "queries": {"end": q(artifacts=["z"], artifact_names=True)},
    }
    run_parity(tmp_path, oracle_python, "linear_flow.py", steps, config)
