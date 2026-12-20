import time

from helpers import (
    end_value,
    list_tasks,
    load_run,
    load_task,
    run_flow,
)


def test_branch_flow_joins_inputs_and_merges(tmp_path):
    result = run_flow("branch_flow.py", ["run", "--max-workers", "2"], cwd=tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    out = end_value(tmp_path, "BranchFlow", "1", "result")
    assert out == {
        "total": 5,
        "a_x": 2,
        "b_x": 3,
        "shared": 10,
        "a_only": "A",
        "b_only": "B",
    }
    tasks = list_tasks(tmp_path, "BranchFlow", "1")
    assert [t["step_name"] for t in tasks].count("a") == 1
    assert [t["step_name"] for t in tasks].count("b") == 1
    join_tasks = list_tasks(tmp_path, "BranchFlow", "1", "join")
    assert len(join_tasks) == 1 and join_tasks[0]["status"] == "successful"
    # identical artifact values across tasks share one content-addressed blob
    a_task = list_tasks(tmp_path, "BranchFlow", "1", "a")[0]
    b_task = list_tasks(tmp_path, "BranchFlow", "1", "b")[0]
    assert a_task["artifacts"]["shared"]["sha"] == b_task["artifacts"]["shared"]["sha"]


def test_foreach_flow_order_and_task_metadata(tmp_path):
    result = run_flow("foreach_flow.py", ["run", "--max-workers", "3"], cwd=tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    out = end_value(tmp_path, "ForeachFlow", "1", "result")
    assert out == {"results": ["a:0", "b:1", "c:2"]}

    process_tasks = list_tasks(tmp_path, "ForeachFlow", "1", "process")
    assert len(process_tasks) == 3
    assert [t["foreach_indices"] for t in process_tasks] == [[0], [1], [2]]
    assert all(t["status"] == "successful" for t in process_tasks)
    for task in process_tasks:
        assert task["foreach_stack"][0]["size"] == 3
        assert "input_sha" in task["foreach_stack"][0]
    # join runs once, under the popped (empty) foreach stack
    join_tasks = list_tasks(tmp_path, "ForeachFlow", "1", "join")
    assert len(join_tasks) == 1
    assert join_tasks[0]["foreach_stack"] == []


def test_nested_foreach_flow(tmp_path):
    result = run_flow("nested_flow.py", ["run", "--max-workers", "3"], cwd=tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    out = end_value(tmp_path, "NestedForeachFlow", "1", "result")
    assert out == {
        "matrix": [
            [[10, 1, 0, 2], [20, 1, 1, 2]],
            [[10, 2, 0, 2], [20, 2, 1, 2]],
        ]
    }
    inner_tasks = list_tasks(tmp_path, "NestedForeachFlow", "1", "inner_step")
    assert len(inner_tasks) == 4
    assert sorted(t["foreach_indices"] for t in inner_tasks) == [
        [0, 0],
        [0, 1],
        [1, 0],
        [1, 1],
    ]
    outer_join = list_tasks(tmp_path, "NestedForeachFlow", "1", "outer_join")
    assert len(outer_join) == 1 and outer_join[0]["foreach_stack"] == []


def test_merge_artifacts_include_exclude_semantics(tmp_path):
    result = run_flow("merge_include_flow.py", ["run", "--max-workers", "2"], cwd=tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    out = end_value(tmp_path, "MergeIncludeFlow", "1", "result")
    assert out == {
        "x": 1,
        "common": 5,
        "pass_down": "a",
        "from_a": 6,
        "has_y": False,
    }


def test_merge_conflict_fails_join_step(tmp_path):
    result = run_flow("merge_conflict_flow.py", ["run", "--max-workers", "2"], cwd=tmp_path)
    assert result.returncode == 1
    assert "UnhandledInMergeArtifactsException" in result.stdout
    assert "conflicting values for: x" in result.stdout
    assert "Workflow failed. Step join" in result.stdout
    run = load_run(tmp_path, "MergeConflictFlow", "1")
    assert run["status"] == "failed"
    assert run["error"]["step"] == "join"
    join_task = list_tasks(tmp_path, "MergeConflictFlow", "1", "join")[0]
    assert join_task["status"] == "failed"
    assert join_task["error"]["type"] == "UnhandledInMergeArtifactsException"
    # both branch tasks succeeded and were persisted before the join failed
    assert list_tasks(tmp_path, "MergeConflictFlow", "1", "a")[0]["status"] == "successful"
    assert list_tasks(tmp_path, "MergeConflictFlow", "1", "b")[0]["status"] == "successful"


def test_switch_runs_only_chosen_branch(tmp_path):
    head = run_flow("switch_flow.py", ["run", "--choice", "head"], cwd=tmp_path)
    assert head.returncode == 0, head.stdout + head.stderr
    assert end_value(tmp_path, "SwitchFlow", "1", "result") == {
        "path": "head",
        "choice": "head",
    }
    steps_run = sorted({t["step_name"] for t in list_tasks(tmp_path, "SwitchFlow", "1")})
    assert steps_run == ["end", "head", "start"]

    tails = run_flow("switch_flow.py", ["run", "--choice", "tails"], cwd=tmp_path)
    assert tails.returncode == 0, tails.stdout + tails.stderr
    assert end_value(tmp_path, "SwitchFlow", "2", "result") == {
        "path": "tails",
        "choice": "tails",
    }
    steps_run2 = sorted({t["step_name"] for t in list_tasks(tmp_path, "SwitchFlow", "2")})
    assert steps_run2 == ["end", "start", "tails"]


def test_parallel_workers_speedup(tmp_path):
    seq_dir = tmp_path / "sequential"
    par_dir = tmp_path / "parallel"
    seq_dir.mkdir()
    par_dir.mkdir()

    start = time.monotonic()
    seq = run_flow(
        "parallel_flow.py", ["run", "--max-workers", "1"], cwd=seq_dir
    )
    seq_elapsed = time.monotonic() - start
    assert seq.returncode == 0, seq.stdout + seq.stderr

    start = time.monotonic()
    par = run_flow(
        "parallel_flow.py", ["run", "--max-workers", "2"], cwd=par_dir
    )
    par_elapsed = time.monotonic() - start
    assert par.returncode == 0, par.stdout + par.stderr

    assert end_value(seq_dir, "ParallelFlow", "1", "result") == {"total": 3}
    assert end_value(par_dir, "ParallelFlow", "1", "result") == {"total": 3}
    assert seq_elapsed >= 2.0, seq_elapsed
    assert par_elapsed <= 1.9, par_elapsed
    assert par_elapsed < seq_elapsed - 0.35, (par_elapsed, seq_elapsed)


def test_resume_clones_successful_tasks_and_reruns_failed(tmp_path):
    marker = tmp_path / "marker.txt"
    env_fail = {"FAIL_B": "1", "MINI_TEST_MARKER": str(marker)}
    first = run_flow("failing_flow.py", ["run", "--max-workers", "2"], cwd=tmp_path, env=env_fail)
    assert first.returncode == 1
    assert marker.read_text().splitlines() == ["a"]
    run1 = load_run(tmp_path, "FailingFlow", "1")
    assert run1["status"] == "failed" and run1["error"]["step"] == "b"
    assert load_task(tmp_path, "FailingFlow", "1", "a", "00002")["status"] == "successful"
    assert load_task(tmp_path, "FailingFlow", "1", "b", "00003")["status"] == "failed"
    assert list_tasks(tmp_path, "FailingFlow", "1", "join") == []

    env_ok = {"FAIL_B": "0", "MINI_TEST_MARKER": str(marker)}
    second = run_flow(
        "failing_flow.py",
        ["resume", "--origin-run-id", "1", "--max-workers", "2"],
        cwd=tmp_path,
        env=env_ok,
    )
    assert second.returncode == 0, second.stdout + second.stderr
    assert "Resuming from run_id=1" in second.stdout
    assert "Task reused from run_id=1" in second.stdout
    # branch a did not run again
    assert marker.read_text().splitlines() == ["a"]

    run2 = load_run(tmp_path, "FailingFlow", "2")
    assert run2["status"] == "successful"
    assert run2["resumed_from"] == "1"
    assert end_value(tmp_path, "FailingFlow", "2", "result") == {"total": 3}

    tasks2 = {t["step_name"]: t for t in list_tasks(tmp_path, "FailingFlow", "2")}
    assert tasks2["start"]["reused_from"]["run_id"] == "1"
    assert tasks2["a"]["reused_from"]["run_id"] == "1"
    assert tasks2["b"]["reused_from"] is None
    assert tasks2["b"]["status"] == "successful"
    assert tasks2["join"]["reused_from"] is None
    assert tasks2["end"]["reused_from"] is None


def test_resume_defaults_to_latest_run(tmp_path):
    marker = tmp_path / "marker.txt"
    first = run_flow(
        "failing_flow.py",
        ["run"],
        cwd=tmp_path,
        env={"FAIL_B": "1", "MINI_TEST_MARKER": str(marker)},
    )
    assert first.returncode == 1
    second = run_flow(
        "failing_flow.py",
        ["resume"],
        cwd=tmp_path,
        env={"FAIL_B": "0", "MINI_TEST_MARKER": str(marker)},
    )
    assert second.returncode == 0, second.stdout + second.stderr
    assert load_run(tmp_path, "FailingFlow", "2")["resumed_from"] == "1"
    assert marker.read_text().splitlines() == ["a"]


def test_resume_errors_without_origin(tmp_path):
    empty = tmp_path / "empty"
    empty.mkdir()
    result = run_flow("linear_flow.py", ["resume"], cwd=empty)
    assert result.returncode == 1
    assert "No previous run found" in result.stderr

    missing = run_flow(
        "linear_flow.py", ["resume", "--origin-run-id", "99"], cwd=empty
    )
    assert missing.returncode == 1
    assert "Error:" in missing.stderr


def test_resume_of_successful_run_reuses_everything(tmp_path):
    first = run_flow("linear_flow.py", ["run"], cwd=tmp_path)
    assert first.returncode == 0
    second = run_flow("linear_flow.py", ["resume"], cwd=tmp_path)
    assert second.returncode == 0, second.stdout + second.stderr
    run2 = load_run(tmp_path, "LinearFlow", "2")
    assert run2["status"] == "successful" and run2["resumed_from"] == "1"
    tasks2 = list_tasks(tmp_path, "LinearFlow", "2")
    assert len(tasks2) == 3
    assert all(t["reused_from"] is not None for t in tasks2)
    assert end_value(tmp_path, "LinearFlow", "2", "z") == 9
