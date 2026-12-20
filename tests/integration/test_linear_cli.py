from helpers import (
    end_value,
    list_tasks,
    load_artifact,
    load_run,
    load_task,
    run_flow,
)


def test_linear_run_persists_artifacts_and_metadata(tmp_path):
    result = run_flow("linear_flow.py", ["run"], cwd=tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Run LinearFlow (run_id=1) started" in result.stdout
    assert "Workflow succeeded." in result.stdout

    run = load_run(tmp_path, "LinearFlow", "1")
    assert run["status"] == "successful"
    assert run["resumed_from"] is None
    assert run["end_task_id"] == "00003"

    end_task = load_task(tmp_path, "LinearFlow", "1", "end", "00003")
    assert end_task["status"] == "successful"
    assert end_task["transition"] is None
    assert end_task["attempts"][0]["status"] == "successful"
    assert load_artifact(tmp_path, "LinearFlow", end_task, "x") == 1
    assert load_artifact(tmp_path, "LinearFlow", end_task, "y") == 3
    assert load_artifact(tmp_path, "LinearFlow", end_task, "z") == 9

    start_task = load_task(tmp_path, "LinearFlow", "1", "start", "00001")
    assert start_task["transition"] == {"kind": "linear", "targets": ["middle"]}
    assert load_artifact(tmp_path, "LinearFlow", start_task, "x") == 1

    log_file = (
        tmp_path
        / ".metaflow"
        / "LinearFlow"
        / "runs"
        / "1"
        / "logs"
        / "start_00001_attempt1.log"
    )
    assert log_file.is_file()
    assert not list(
        (tmp_path / ".metaflow" / "LinearFlow" / "runs" / "1" / "tmp").glob("*")
    )


def test_second_run_gets_new_id_and_latest_pointer(tmp_path):
    first = run_flow("linear_flow.py", ["run"], cwd=tmp_path)
    second = run_flow("linear_flow.py", ["run"], cwd=tmp_path)
    assert first.returncode == 0 and second.returncode == 0
    assert "run_id=2" in second.stdout
    latest = (tmp_path / ".metaflow" / "LinearFlow" / "latest_run").read_text().strip()
    assert latest == "2"
    runs_dir = tmp_path / ".metaflow" / "LinearFlow" / "runs"
    assert sorted(p.name for p in runs_dir.iterdir() if p.is_dir()) == ["1", "2"]
    assert load_run(tmp_path, "LinearFlow", "2")["status"] == "successful"


def test_step_stdout_is_prefixed_and_logged(tmp_path):
    flow = tmp_path / "print_flow.py"
    flow.write_text(
        "from mini_metaflow import FlowSpec, step\n"
        "\n"
        "class PrintFlow(FlowSpec):\n"
        "    @step\n"
        "    def start(self):\n"
        "        print('hello from start')\n"
        "        self.next(self.end)\n"
        "    @step\n"
        "    def end(self):\n"
        "        print('hello from end')\n"
        "\n"
        "if __name__ == '__main__':\n"
        "    PrintFlow()\n",
        encoding="utf-8",
    )
    result = run_flow(str(flow), ["run"], cwd=tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "[1/start/00001] hello from start" in result.stdout
    assert "[1/end/00002] hello from end" in result.stdout
    log_file = (
        tmp_path
        / ".metaflow"
        / "PrintFlow"
        / "runs"
        / "1"
        / "logs"
        / "start_00001_attempt1.log"
    )
    assert "hello from start" in log_file.read_text()


def test_parameters_defaults_and_overrides(tmp_path):
    first = run_flow("params_flow.py", ["run", "--req", "4"], cwd=tmp_path)
    assert first.returncode == 0, first.stdout + first.stderr
    summary = end_value(tmp_path, "ParamsFlow", "1", "summary")
    assert summary == {
        "alpha": 0.01,
        "count": 3,
        "label": "base",
        "gdp": {"US": 1939},
        "req": 4,
    }
    assert end_value(tmp_path, "ParamsFlow", "1", "done") == 12
    assert load_run(tmp_path, "ParamsFlow", "1")["parameters"] == summary

    second = run_flow(
        "params_flow.py",
        [
            "run",
            "--req",
            "3",
            "--alpha",
            "0.5",
            "--count",
            "2",
            "--label",
            "hi",
            "--gdp",
            '{"US": 1, "FR": 2}',
        ],
        cwd=tmp_path,
    )
    assert second.returncode == 0, second.stdout + second.stderr
    summary2 = end_value(tmp_path, "ParamsFlow", "2", "summary")
    assert summary2 == {
        "alpha": 0.5,
        "count": 2,
        "label": "hi",
        "gdp": {"US": 1, "FR": 2},
        "req": 3,
    }
    assert end_value(tmp_path, "ParamsFlow", "2", "done") == 6


def test_parameter_cli_errors(tmp_path):
    missing_dir = tmp_path / "missing"
    missing_dir.mkdir()
    result = run_flow("params_flow.py", ["run"], cwd=missing_dir)
    assert result.returncode == 1
    assert "required" in result.stderr
    assert not (missing_dir / ".metaflow").exists()

    unknown = run_flow(
        "params_flow.py", ["run", "--req", "1", "--bogus", "2"], cwd=tmp_path
    )
    assert unknown.returncode == 1
    assert "Unknown option or parameter --bogus" in unknown.stderr

    bad_int = run_flow("params_flow.py", ["run", "--req", "nope"], cwd=tmp_path)
    assert bad_int.returncode == 1
    assert "expected int" in bad_int.stderr

    bad_json = run_flow(
        "params_flow.py", ["run", "--req", "1", "--gdp", "{bad"], cwd=tmp_path
    )
    assert bad_json.returncode == 1
    assert "invalid JSON" in bad_json.stderr

    duplicate = run_flow(
        "params_flow.py", ["run", "--req", "1", "--req", "2"], cwd=tmp_path
    )
    assert duplicate.returncode == 1
    assert "more than once" in duplicate.stderr


def test_boolean_parameter_flag_forms(tmp_path):
    flow = tmp_path / "bool_flow.py"
    flow.write_text(
        "from mini_metaflow import FlowSpec, Parameter, step\n"
        "\n"
        "class BoolFlow(FlowSpec):\n"
        "    flag = Parameter('flag', default=False)\n"
        "    number = Parameter('number', type=int, default=1)\n"
        "    @step\n"
        "    def start(self):\n"
        "        self.next(self.end)\n"
        "    @step\n"
        "    def end(self):\n"
        "        self.result = {'flag': self.flag, 'number': self.number}\n"
        "\n"
        "if __name__ == '__main__':\n"
        "    BoolFlow()\n",
        encoding="utf-8",
    )
    cases = [
        (["run"], False),
        (["run", "--flag", "true"], True),
        (["run", "--flag", "false"], False),
        (["run", "--flag=true"], True),
        (["run", "--flag=false"], False),
        (["run", "--flag", "true", "--number", "-5"], True),
    ]
    for index, (args, expected_flag) in enumerate(cases, start=1):
        result = run_flow(str(flow), args, cwd=tmp_path)
        assert result.returncode == 0, result.stdout + result.stderr
        out = end_value(tmp_path, "BoolFlow", str(index), "result")
        assert out["flag"] is expected_flag, (args, out)
        if "--number" in args:
            assert out["number"] == -5

    # Like real Metaflow, boolean parameters require an explicit value.
    bare = run_flow(str(flow), ["run", "--flag"], cwd=tmp_path)
    assert bare.returncode != 0
    assert "requires a value" in bare.stderr
    negated = run_flow(str(flow), ["run", "--no-flag"], cwd=tmp_path)
    assert negated.returncode != 0
    assert "Unknown option or parameter --no-flag" in negated.stderr


def test_run_help_lists_parameters_and_options(tmp_path):
    result = run_flow("params_flow.py", ["run", "--help"], cwd=tmp_path)
    assert result.returncode == 0
    assert "--req INT (required)" in result.stdout
    assert "--alpha FLOAT [default: 0.01]" in result.stdout
    assert "Learning rate" in result.stdout
    assert "--max-workers" in result.stdout


def test_show_check_and_usage(tmp_path):
    valid = run_flow("branch_flow.py", ["check"], cwd=tmp_path)
    assert valid.returncode == 0
    assert "Flow BranchFlow is valid." in valid.stdout

    shown = run_flow("linear_flow.py", ["show"], cwd=tmp_path)
    assert shown.returncode == 0
    assert "Flow *LinearFlow*" in shown.stdout
    assert "Step *start*" in shown.stdout
    assert "=> middle" in shown.stdout

    usage = run_flow("linear_flow.py", [], cwd=tmp_path)
    assert usage.returncode == 0
    assert "Usage:" in usage.stdout
    assert "run" in usage.stdout and "resume" in usage.stdout

    unknown = run_flow("linear_flow.py", ["frobnicate"], cwd=tmp_path)
    assert unknown.returncode == 1
    assert "Unknown command" in unknown.stderr

    invalid_flow = tmp_path / "invalid_flow.py"
    invalid_flow.write_text(
        "from mini_metaflow import FlowSpec, step\n"
        "\n"
        "class InvalidFlow(FlowSpec):\n"
        "    @step\n"
        "    def start(self):\n"
        "        self.next(self.end)\n"
        "    @step\n"
        "    def middle(self):\n"
        "        pass\n"
        "\n"
        "if __name__ == '__main__':\n"
        "    InvalidFlow()\n",
        encoding="utf-8",
    )
    checked = run_flow(str(invalid_flow), ["check"], cwd=tmp_path)
    assert checked.returncode == 1
    assert "end step" in checked.stdout.lower()
    shown_invalid = run_flow(str(invalid_flow), ["show"], cwd=tmp_path)
    assert shown_invalid.returncode == 1
    assert "Flow validation failed" in shown_invalid.stderr


def test_failed_linear_step_exit_code_and_metadata(tmp_path):
    flow = tmp_path / "boom_flow.py"
    flow.write_text(
        "from mini_metaflow import FlowSpec, step\n"
        "\n"
        "class BoomFlow(FlowSpec):\n"
        "    @step\n"
        "    def start(self):\n"
        "        self.next(self.boom)\n"
        "    @step\n"
        "    def boom(self):\n"
        "        self.partial = 1\n"
        "        raise RuntimeError('explode')\n"
        "        self.next(self.end)\n"
        "    @step\n"
        "    def end(self):\n"
        "        pass\n"
        "\n"
        "if __name__ == '__main__':\n"
        "    BoomFlow()\n",
        encoding="utf-8",
    )
    result = run_flow(str(flow), ["run"], cwd=tmp_path)
    assert result.returncode == 1
    assert "Workflow failed. Step boom" in result.stdout
    run = load_run(tmp_path, "BoomFlow", "1")
    assert run["status"] == "failed"
    assert run["error"]["step"] == "boom"
    assert run["error"]["task_id"] == "00002"
    assert run["error"]["error"]["type"] == "RuntimeError"
    assert "explode" in run["error"]["error"]["message"]
    boom_task = load_task(tmp_path, "BoomFlow", "1", "boom", "00002")
    assert boom_task["status"] == "failed"
    # Like Metaflow, a failed task still persists artifacts created before failing.
    assert set(boom_task["artifacts"]) == {"name", "partial"}
    assert load_artifact(tmp_path, "BoomFlow", boom_task, "partial") == 1
    assert load_artifact(tmp_path, "BoomFlow", boom_task, "name") == "BoomFlow"
    assert boom_task["error"]["type"] == "RuntimeError"
    assert boom_task["attempts"][0]["status"] == "failed"
    start_task = load_task(tmp_path, "BoomFlow", "1", "start", "00001")
    assert start_task["status"] == "successful"
    # a rerun still gets a new run id even after a failure
    rerun = run_flow(str(flow), ["run"], cwd=tmp_path)
    assert rerun.returncode == 1
    assert load_run(tmp_path, "BoomFlow", "2")["status"] == "failed"


def test_parameter_readonly_at_runtime(tmp_path):
    flow = tmp_path / "readonly_flow.py"
    flow.write_text(
        "from mini_metaflow import FlowSpec, Parameter, step\n"
        "\n"
        "class ReadonlyFlow(FlowSpec):\n"
        "    alpha = Parameter('alpha', default=1)\n"
        "    @step\n"
        "    def start(self):\n"
        "        self.alpha = 5\n"
        "        self.next(self.end)\n"
        "    @step\n"
        "    def end(self):\n"
        "        pass\n"
        "\n"
        "if __name__ == '__main__':\n"
        "    ReadonlyFlow()\n",
        encoding="utf-8",
    )
    result = run_flow(str(flow), ["run"], cwd=tmp_path)
    assert result.returncode == 1
    assert "read-only" in result.stdout
    task = load_task(tmp_path, "ReadonlyFlow", "1", "start", "00001")
    assert task["status"] == "failed"
    assert "read-only" in task["error"]["message"]
