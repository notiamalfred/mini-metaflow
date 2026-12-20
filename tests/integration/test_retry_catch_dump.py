import pickle

from helpers import (
    end_value,
    list_tasks,
    load_artifact,
    load_run,
    load_task,
    run_flow,
)
from mini_metaflow.exceptions import CaughtException


def test_retry_transient_failure_succeeds(tmp_path):
    counter = tmp_path / "counter.txt"
    result = run_flow(
        "retry_flow.py", ["run"], cwd=tmp_path, env={"MINI_TEST_COUNTER": str(counter)}
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert counter.read_text().splitlines() == ["attempt", "attempt"]
    assert "retrying (1/2) in 0s" in result.stdout
    assert end_value(tmp_path, "RetryFlow", "1", "result") == {"attempts_seen": 2}

    task = load_task(tmp_path, "RetryFlow", "1", "start", "00001")
    assert task["status"] == "successful"
    assert [a["status"] for a in task["attempts"]] == ["failed", "successful"]
    assert task["attempts"][0]["error"]["type"] == "RuntimeError"
    logs = tmp_path / ".metaflow" / "RetryFlow" / "runs" / "1" / "logs"
    assert (logs / "start_00001_attempt1.log").is_file()
    assert (logs / "start_00001_attempt2.log").is_file()


def test_retry_exhausted_fails_after_times_plus_one_attempts(tmp_path):
    counter = tmp_path / "counter.txt"
    result = run_flow(
        "retry_fail_flow.py",
        ["run"],
        cwd=tmp_path,
        env={"MINI_TEST_COUNTER": str(counter)},
    )
    assert result.returncode == 1
    # @retry(times=1) => 1 initial attempt + 1 retry = 2 attempts
    assert len(counter.read_text().splitlines()) == 2
    assert "Workflow failed. Step start" in result.stdout
    run = load_run(tmp_path, "RetryFailFlow", "1")
    assert run["status"] == "failed"
    task = load_task(tmp_path, "RetryFailFlow", "1", "start", "00001")
    assert task["status"] == "failed"
    assert len(task["attempts"]) == 2
    assert all(a["status"] == "failed" for a in task["attempts"])


def test_retry_zero_disables_retries(tmp_path):
    flow = tmp_path / "retry_zero_flow.py"
    flow.write_text(
        "import os\n"
        "from mini_metaflow import FlowSpec, retry, step\n"
        "\n"
        "class RetryZeroFlow(FlowSpec):\n"
        "    @step\n"
        "    @retry(times=0)\n"
        "    def start(self):\n"
        "        with open(os.environ['MINI_TEST_COUNTER'], 'a') as h:\n"
        "            h.write('attempt\\n')\n"
        "        raise RuntimeError('nope')\n"
        "        self.next(self.end)\n"
        "    @step\n"
        "    def end(self):\n"
        "        pass\n"
        "\n"
        "if __name__ == '__main__':\n"
        "    RetryZeroFlow()\n",
        encoding="utf-8",
    )
    counter = tmp_path / "counter.txt"
    result = run_flow(
        str(flow), ["run"], cwd=tmp_path, env={"MINI_TEST_COUNTER": str(counter)}
    )
    assert result.returncode == 1
    assert len(counter.read_text().splitlines()) == 1
    task = load_task(tmp_path, "RetryZeroFlow", "1", "start", "00001")
    assert len(task["attempts"]) == 1


def test_catch_failure_continues_flow_and_sets_var(tmp_path):
    result = run_flow("catch_flow.py", ["run"], cwd=tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "@catch caught an exception from step start" in result.stdout
    assert end_value(tmp_path, "CatchFlow", "1", "result") == {
        "caught": True,
        "ok": False,
    }
    start_task = load_task(tmp_path, "CatchFlow", "1", "start", "00001")
    assert start_task["status"] == "successful"
    assert start_task["caught"] is True
    assert start_task["error"]["type"] == "ValueError"
    assert "caught boom" in start_task["error"]["message"]
    assert [a["status"] for a in start_task["attempts"]] == ["failed", "successful"]
    caught = load_artifact(tmp_path, "CatchFlow", start_task, "err")
    assert isinstance(caught, CaughtException)
    assert caught.type_name == "ValueError"
    assert "caught boom" in str(caught)


def test_catch_success_sets_var_none(tmp_path):
    result = run_flow(
        "catch_flow.py", ["run", "--should_fail", "no"], cwd=tmp_path
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert end_value(tmp_path, "CatchFlow", "1", "result") == {
        "caught": False,
        "ok": True,
    }
    start_task = load_task(tmp_path, "CatchFlow", "1", "start", "00001")
    assert start_task["caught"] is False
    assert start_task["error"] is None
    assert len(start_task["attempts"]) == 1
    assert load_artifact(tmp_path, "CatchFlow", start_task, "err") is None


def test_retry_then_catch_after_exhaustion(tmp_path):
    counter = tmp_path / "counter.txt"
    result = run_flow(
        "retry_catch_fail_flow.py",
        ["run"],
        cwd=tmp_path,
        env={"MINI_TEST_COUNTER": str(counter)},
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert len(counter.read_text().splitlines()) == 2  # 1 initial + 1 retry
    assert end_value(tmp_path, "RetryCatchFlow", "1", "result") == {"caught": True}
    task = load_task(tmp_path, "RetryCatchFlow", "1", "start", "00001")
    assert task["status"] == "successful" and task["caught"] is True
    assert [a["status"] for a in task["attempts"]] == [
        "failed",
        "failed",
        "successful",
    ]


def test_catch_forbidden_on_foreach_and_switch(tmp_path):
    for name, body in [
        (
            "foreach",
            "    @step\n"
            "    @catch(var='err')\n"
            "    def start(self):\n"
            "        self.next(self.a, foreach='items')\n"
            "    @step\n"
            "    def a(self):\n"
            "        self.next(self.join)\n"
            "    @step\n"
            "    def join(self, inputs):\n"
            "        self.next(self.end)\n"
            "    @step\n"
            "    def end(self):\n"
            "        pass\n",
        ),
        (
            "switch",
            "    @step\n"
            "    @catch(var='err')\n"
            "    def start(self):\n"
            "        self.next({'x': self.a, 'y': self.b}, condition='c')\n"
            "    @step\n"
            "    def a(self):\n"
            "        self.next(self.end)\n"
            "    @step\n"
            "    def b(self):\n"
            "        self.next(self.end)\n"
            "    @step\n"
            "    def end(self):\n"
            "        pass\n",
        ),
    ]:
        flow = tmp_path / ("bad_catch_%s.py" % name)
        flow.write_text(
            "from mini_metaflow import FlowSpec, catch, step\n"
            "\n"
            "class BadCatch_%s(FlowSpec):\n" % name.capitalize()
            + body
            + "\nif __name__ == '__main__':\n"
            "    BadCatch_%s()\n" % name.capitalize(),
            encoding="utf-8",
        )
        checked = run_flow(str(flow), ["check"], cwd=tmp_path)
        assert checked.returncode == 1
        assert "@catch" in checked.stdout


def test_dump_single_step_and_task(tmp_path):
    assert run_flow("linear_flow.py", ["run"], cwd=tmp_path).returncode == 0

    whole_step = run_flow("linear_flow.py", ["dump", "1/end"], cwd=tmp_path)
    assert whole_step.returncode == 0, whole_step.stderr
    assert "Dumping output of run_id=1 step=end task_id=00003" in whole_step.stdout
    assert "x: 1" in whole_step.stdout
    assert "y: 3" in whole_step.stdout
    assert "z: 9" in whole_step.stdout

    included = run_flow(
        "linear_flow.py",
        ["dump", "1/start/00001", "--include", "x", "--max-value-size", "0"],
        cwd=tmp_path,
    )
    assert included.returncode == 0
    assert "x\n" in included.stdout
    assert "y" not in included.stdout
    assert "Dumping output of run_id=1 step=start task_id=00001" in included.stdout

    truncated = run_flow(
        "linear_flow.py", ["dump", "1/start/00001", "--include", "x"], cwd=tmp_path
    )
    assert "x: 1" in truncated.stdout


def test_dump_foreach_tasks_and_pickle_file(tmp_path):
    assert run_flow("foreach_flow.py", ["run"], cwd=tmp_path).returncode == 0
    out_file = tmp_path / "dumped.pkl"
    result = run_flow(
        "foreach_flow.py",
        ["dump", "1/process", "--include", "processed", "--file", str(out_file)],
        cwd=tmp_path,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.count("Dumping output of run_id=1 step=process") == 3
    for expected in ("a:0", "b:1", "c:2"):
        assert "processed: '%s'" % expected in result.stdout
    payload = pickle.loads(out_file.read_bytes())
    assert isinstance(payload, dict) and len(payload) == 3
    assert sorted(v["processed"] for v in payload.values()) == ["a:0", "b:1", "c:2"]

    linear_dir = tmp_path / "linear"
    linear_dir.mkdir()
    assert run_flow("linear_flow.py", ["run"], cwd=linear_dir).returncode == 0
    single_file = tmp_path / "single.pkl"
    single = run_flow(
        "linear_flow.py",
        ["dump", "1/end", "--file", str(single_file)],
        cwd=linear_dir,
    )
    assert single.returncode == 0
    single_payload = pickle.loads(single_file.read_bytes())
    assert single_payload == {"name": "LinearFlow", "x": 1, "y": 3, "z": 9}


def test_dump_errors_and_help(tmp_path):
    assert run_flow("linear_flow.py", ["run"], cwd=tmp_path).returncode == 0
    help_result = run_flow("linear_flow.py", ["dump", "--help"], cwd=tmp_path)
    assert help_result.returncode == 0
    assert "RUN_ID/STEP_NAME" in help_result.stdout

    bad_path = run_flow("linear_flow.py", ["dump", "1"], cwd=tmp_path)
    assert bad_path.returncode == 1
    assert "input path" in bad_path.stderr

    missing_step = run_flow("linear_flow.py", ["dump", "1/nope"], cwd=tmp_path)
    assert missing_step.returncode == 1
    assert "No tasks found" in missing_step.stderr

    missing_run = run_flow("linear_flow.py", ["dump", "99/end"], cwd=tmp_path)
    assert missing_run.returncode == 1
    assert "Error:" in missing_run.stderr
