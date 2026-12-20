from datetime import datetime

import pytest

from helpers import end_value, load_task, run_flow
from mini_metaflow import DataArtifact, Flow, Metaflow, Run, Step, Task
from mini_metaflow.exceptions import MetaflowException, MetaflowNotFound


def test_client_navigation_over_linear_run(tmp_path, monkeypatch):
    result = run_flow("linear_flow.py", ["run"], cwd=tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    monkeypatch.chdir(tmp_path)

    mf = Metaflow()
    assert [f.name for f in mf.flows] == ["LinearFlow"]
    assert len(mf) == 1
    assert list(mf)[0].pathspec == "LinearFlow"

    flow = Flow("LinearFlow")
    assert flow.pathspec == "LinearFlow"
    assert flow.path_components == ["LinearFlow"]
    assert flow.parent is None  # matches real Metaflow's Flow.parent
    assert flow.id == "LinearFlow"
    assert isinstance(flow.created_at, datetime)
    assert len(flow) == 1
    run = flow.latest_run
    assert run.id == "1"
    assert run.pathspec == "LinearFlow/1"
    assert run.successful and run.finished
    assert isinstance(run.created_at, datetime)
    assert isinstance(run.finished_at, datetime)
    assert run.parent.name == "LinearFlow"
    assert [r.id for r in flow.runs] == ["1"]
    assert [r.id for r in flow.runs()] == ["1"]
    assert flow["1"].pathspec == "LinearFlow/1"
    assert flow.latest_successful_run.id == "1"

    steps = run.steps
    assert sorted(s.name for s in steps) == ["end", "middle", "start"]
    assert sorted(s.name for s in run.steps()) == ["end", "middle", "start"]
    assert run["middle"].pathspec == "LinearFlow/1/middle"
    mid = Step("LinearFlow/1/middle")
    assert mid.task.data.y == 3
    assert mid.task.task_id == "00002"
    assert mid.task.step_name == "middle"
    assert isinstance(mid.finished_at, datetime)

    end_task = Task("LinearFlow/1/end/00003")
    assert end_task.data.z == 9
    assert end_task.data["y"] == 3
    assert end_task.data.name == "LinearFlow"
    assert end_task.data.to_dict() == {
        "name": "LinearFlow",
        "x": 1,
        "y": 3,
        "z": 9,
    }
    assert set(end_task.data.keys()) == {"name", "x", "y", "z"}
    assert "x" in end_task.data and len(end_task.data) == 4
    assert end_task.successful and end_task.finished
    assert end_task.exception is None
    assert end_task.attempts and end_task.attempts[0]["status"] == "successful"
    assert end_task.path_components == ["LinearFlow", "1", "end", "00003"]
    assert end_task.parent.pathspec == "LinearFlow/1/end"

    assert run.data.z == 9
    assert run.data["x"] == 1
    assert run.end_task.pathspec == "LinearFlow/1/end/00003"
    assert run.end_task.id == "00003"
    assert run.end_task.step_name == "end"

    artifacts = end_task.artifacts
    assert set(artifacts.keys()) == {"name", "x", "y", "z"}
    assert len(artifacts) == 4
    assert "x" in artifacts and "nope" not in artifacts
    assert all(isinstance(a, DataArtifact) for a in artifacts)
    assert artifacts.z.data == 9
    assert artifacts["z"].data == 9
    art = end_task["x"]
    assert isinstance(art, DataArtifact)
    assert art.pathspec == "LinearFlow/1/end/00003/x"
    assert art.path_components == ["LinearFlow", "1", "end", "00003", "x"]
    assert art.name == "x"
    assert art.data == 1
    assert art.sha == end_task.meta["artifacts"]["x"]["sha"]
    assert art.size == end_task.meta["artifacts"]["x"]["size"]
    assert art.task.pathspec == end_task.pathspec
    assert art.parent.pathspec == end_task.pathspec
    assert art.created_at == end_task.created_at
    assert DataArtifact("LinearFlow/1/end/00003/y").data == 3
    assert str(flow) == "LinearFlow"
    assert "Flow" in repr(flow) and "LinearFlow" in repr(flow)


def test_client_over_branch_foreach_and_switch(tmp_path, monkeypatch):
    assert run_flow("branch_flow.py", ["run"], cwd=tmp_path).returncode == 0
    monkeypatch.chdir(tmp_path)
    run = Flow("BranchFlow").latest_run
    assert run.data.result == {
        "total": 5,
        "a_x": 2,
        "b_x": 3,
        "shared": 10,
        "a_only": "A",
        "b_only": "B",
    }
    assert Step("BranchFlow/1/a").task.data.a_only == "A"
    assert run.data.total == 5

    assert run_flow("foreach_flow.py", ["run"], cwd=tmp_path).returncode == 0
    step = Step("ForeachFlow/1/process")
    tasks = step.tasks
    assert len(tasks) == 3
    assert len(step) == 3
    assert sorted(t.data.processed for t in tasks) == ["a:0", "b:1", "c:2"]
    assert sorted(t.data.processed for t in step.tasks()) == ["a:0", "b:1", "c:2"]
    assert step.task.data.processed in {"a:0", "b:1", "c:2"}
    assert isinstance(step.finished_at, datetime)
    first_id = tasks[0].id
    assert step[first_id].id == first_id
    run = Flow("ForeachFlow").latest_run
    assert run.data.results == ["a:0", "b:1", "c:2"]

    assert run_flow("switch_flow.py", ["run", "--choice", "head"], cwd=tmp_path).returncode == 0
    run = Flow("SwitchFlow").latest_run
    assert run.data.result == {"path": "head", "choice": "head"}
    with pytest.raises(KeyError):
        run["tails"]


def test_client_latest_successful_selection_across_failures(tmp_path, monkeypatch):
    fail = run_flow("failing_flow.py", ["run"], cwd=tmp_path, env={"FAIL_B": "1"})
    assert fail.returncode == 1
    monkeypatch.chdir(tmp_path)
    flow = Flow("FailingFlow")
    assert flow.latest_successful_run is None
    failed_run = flow.latest_run
    assert failed_run.id == "1"
    assert failed_run.status == "failed"
    assert failed_run.successful is False
    # Matches real Metaflow local metadata: failed runs/tasks report finished=False;
    # failed tasks still carry a finished_at timestamp.
    assert failed_run.finished is False
    assert failed_run.finished_at is None
    assert failed_run.end_task is None
    with pytest.raises(MetaflowException, match="no end task"):
        _ = failed_run.data
    failed_task = Step("FailingFlow/1/b").task
    assert failed_task.successful is False and failed_task.finished is False
    assert isinstance(failed_task.finished_at, datetime)
    assert failed_task.exception["type"] == "ValueError"
    assert "boom in b" in failed_task.exception["message"]
    assert Step("FailingFlow/1/a").task.successful is True
    assert Step("FailingFlow/1/a").task.data.x == 1

    resumed = run_flow(
        "failing_flow.py",
        ["resume", "--origin-run-id", "1"],
        cwd=tmp_path,
        env={"FAIL_B": "0"},
    )
    assert resumed.returncode == 0, resumed.stdout + resumed.stderr
    flow = Flow("FailingFlow")  # fresh view
    assert flow.latest_run.id == "2"
    assert flow.latest_run.successful is True
    assert flow.latest_successful_run.id == "2"
    assert flow.latest_run.data.result == {"total": 3}

    failed_again = run_flow("failing_flow.py", ["run"], cwd=tmp_path, env={"FAIL_B": "1"})
    assert failed_again.returncode == 1
    flow = Flow("FailingFlow")
    assert [r.id for r in flow.runs] == ["3", "2", "1"]
    assert flow.latest_run.id == "3"
    assert flow.latest_run.status == "failed"
    assert flow.latest_successful_run.id == "2"


def test_client_empty_datastore_and_errors(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert Metaflow().flows == []
    with pytest.raises(MetaflowNotFound):
        Flow("Nope")
    with pytest.raises(MetaflowNotFound):
        Run("Nope/1")

    assert run_flow("linear_flow.py", ["run"], cwd=tmp_path).returncode == 0
    flow = Flow("LinearFlow")
    with pytest.raises(KeyError):
        _ = flow["99"]
    with pytest.raises(MetaflowNotFound):
        Run("LinearFlow/99")
    with pytest.raises(MetaflowNotFound):
        Step("LinearFlow/1/nope")
    run = flow.latest_run
    with pytest.raises(KeyError):
        _ = run["nope"]
    with pytest.raises(KeyError):
        _ = run["end"]["99999"]
    task = run.end_task
    with pytest.raises(KeyError):
        _ = task["nope"]
    with pytest.raises(AttributeError):
        _ = task.data.nope
    with pytest.raises(MetaflowNotFound):
        DataArtifact("LinearFlow/1/end/00003/nope")
    with pytest.raises(MetaflowNotFound):
        Task("LinearFlow/1/end/99999")
    with pytest.raises(MetaflowException):
        Flow("LinearFlow/1")
    with pytest.raises(MetaflowException):
        Run("LinearFlow")
    with pytest.raises(MetaflowException):
        Step("LinearFlow/1")
    with pytest.raises(MetaflowException):
        Task("LinearFlow/1/end")
    with pytest.raises(MetaflowException):
        DataArtifact("LinearFlow/1/end/00003")
    with pytest.raises(MetaflowException):
        Flow("")


def test_client_data_returns_pickled_python_values(tmp_path, monkeypatch):
    assert run_flow("nested_flow.py", ["run"], cwd=tmp_path).returncode == 0
    monkeypatch.chdir(tmp_path)
    matrix = Flow("NestedForeachFlow").latest_run.data.result["matrix"]
    assert isinstance(matrix, list)
    assert matrix == [
        [[10, 1, 0, 2], [20, 1, 1, 2]],
        [[10, 2, 0, 2], [20, 2, 1, 2]],
    ]
    inner_values = sorted(
        t.data.value for t in Step("NestedForeachFlow/1/inner_step").tasks
    )
    assert inner_values == [10, 10, 20, 20]
