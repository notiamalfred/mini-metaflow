# mini-metaflow

A compact, clean-room local reimplementation of [Metaflow](https://metaflow.org/)'s core execution
model (Metaflow was created by Netflix; https://github.com/Netflix/metaflow, Apache-2.0).

`mini_metaflow` is an original, pure-stdlib Python package: define a flow with `FlowSpec`/`@step`,
run it with `python my_flow.py run`, inspect artifacts with the Client API, and recover from failures
with `resume`. No cloud services, databases, or third-party runtime dependencies are required.

> Attribution: inspired by Metaflow's public documentation and observed behavior. No code, assets, or
> docs were copied from Netflix/metaflow. This project is not affiliated with Netflix or Outerbounds.

## Supported subset

- **Flow DSL:** `FlowSpec`, `@step` (plus `@step(start=True)` / `@step(end=True)`), linear transitions,
  static branch/join, `foreach`/join, conditionals/switches, nested constructs, `inputs.<step>.<artifact>`,
  `input`, `index`, `foreach_stack()`, `merge_artifacts(inputs, include=..., exclude=...)`.
- **Parameters:** `Parameter` (str/int/float/bool/JSONType, defaults, required, help) and `JSONType`;
  read-only artifact values available in every step; `run --help` lists them.
- **Persistence:** content-addressed sha256 pickle blobs + atomic JSON run/task metadata per working
  directory under `./.metaflow/<FlowName>/`.
- **CLI:** `run`, `resume`, `show`, `check`, `dump`, `help`/`--help`, `version`; `--max-workers`,
  `--origin-run-id`, `--include`, `--max-value-size`, `--file`.
- **Failure handling:** `@retry(times=..., minutes_between_retries=...)`, `@catch(var=..., print_exception=...)`.
- **Client API:** `Metaflow`, `Flow`, `Run`, `Step`, `Task`, `DataArtifact`; pathspec constructors,
  lazy artifact loading, `runs()/steps()/tasks()` (also accessible as callable list properties),
  `latest_run`, `latest_successful_run`, `data`, `artifacts`, `exception`, `origin_pathspec`.
- **In-flow context:** `current` (`is_running_flow`, `flow_name`, `run_id`, `step_name`, `task_id`,
  `retry_count`, `origin_run_id`, `pathspec`, `namespace`, `username`, `tempdir`).

### Non-goals / not implemented

Cloud/remote execution (Kubernetes, Argo, AWS Batch, S3/GCS/Azure datastores), conda/PyPI
environments, Cards, notebooks, `Config`, `IncludeFile`, `@timeout`, `@project`/namespaces/tags,
recursion, `--max-num-splits`, byte-compatible datastore layout, run-id format, or log formatting.

## Install

Python 3.10+ (development and oracle checks use Python 3.12 via `uv`):

```bash
cd ~/mini-metaflow
uv venv .venv --python 3.12
uv pip install --python .venv/bin/python -e '.[dev]'
```

## Quickstart

Save `demo.py` and run it from a working directory (the `.metaflow/` store is created there):

```python
from mini_metaflow import FlowSpec, Parameter, step


class DemoFlow(FlowSpec):
    count = Parameter("count", type=int, default=3)

    @step
    def start(self):
        self.values = [i * self.count for i in range(3)]
        self.next(self.double, foreach="values")

    @step
    def double(self):
        self.doubled = self.input * 2
        self.next(self.join)

    @step
    def join(self, inputs):
        self.results = [inp.doubled for inp in inputs]
        self.next(self.end)

    @step
    def end(self):
        self.summary = {"results": self.results}
        print(self.summary)


if __name__ == "__main__":
    DemoFlow()
```

```bash
python demo.py run --count 4
python demo.py show
python demo.py check
python demo.py dump 1/end
python demo.py run --help
```

Inspect results from Python in the same working directory:

```python
from mini_metaflow import Flow, Step

run = Flow("DemoFlow").latest_successful_run
print(run.data.summary)                      # {'results': [0, 8, 16]}
print(Step("DemoFlow/1/join").task.data.results)
```

Failure and resume:

```bash
python failing_flow.py run       # fails in one branch; successful tasks are persisted
FAIL_BRANCH=0 python failing_flow.py resume   # new run id; clones successful tasks
```

Runnable examples live in [`examples/`](examples): `hello_flow.py`, `params_flow.py`,
`branch_flow.py`, `foreach_flow.py`, `nested_flow.py`, `switch_flow.py`,
`retry_catch_flow.py`, `failing_flow.py`. Run them from a temp directory so `.metaflow/` stays out of
the repo:

```bash
tmp=$(mktemp -d); cd "$tmp"
YOUR_PATH/mini-metaflow/.venv/bin/python YOUR_PATH/mini-metaflow/examples/foreach_flow.py run
```

## Testing

```bash
cd ~/mini-metaflow
.venv/bin/python -m pytest -q                     # unit + integration + oracle (97 tests)
.venv/bin/python -m pytest -q -m oracle           # differential tests vs real Metaflow
tools/setup_oracle.sh                             # create/refresh .venv-oracle (metaflow==2.19.41)
```

- **Unit tests** (`tests/unit/`): parameters, datastore, decorators/current, AST graph + linter,
  FlowSpec/merge_artifacts, Client API.
- **Integration tests** (`tests/integration/`): CLI subprocess end-to-end runs in temp directories for
  linear, parameters, branch/join, foreach, nested foreach, merge conflicts, switch, parallel timing,
  failure/resume, retry/catch, dump.
- **Oracle differential tests** (`tests/oracle/`): run the same fixture flows (`tests/fixtures/flows/`)
  under `mini_metaflow` and real Metaflow in an isolated `.venv-oracle` (Python 3.12,
  `metaflow==2.19.41`), then compare normalized Client API probe JSON (run/task statuses, artifact
  names/values, step/task counts, error types) and CLI success/failure outcomes. Tests skip with a
  recorded reason if the oracle interpreter is unavailable; override its path with
  `MINI_METAFLOW_ORACLE_PYTHON`.
- Current evidence logs are in `docs/evidence/`; the research log and every finding/hypothesis/
  decision is in [`docs/JOURNAL.md`](docs/JOURNAL.md).

## Architecture (summary)

See [`docs/DESIGN.md`](docs/DESIGN.md) for details.

- Each task runs in an isolated subprocess (`python -m mini_metaflow.worker`), receiving only persisted
  artifact references, parameters, and foreach/join metadata.
- The parent runtime (`runtime.py`) never unpickles user data: it schedules tasks with a
  `ThreadPoolExecutor`, tracks split contexts and join accumulators, handles retries/catch fallback,
  and replays cloned tasks on `resume`.
- Artifacts are pickled (protocol 5), sha256 content-addressed (`blobs/<sha>`), and deduplicated; run
  and task metadata are JSON written atomically via temp file + `os.replace`.
- The static graph (`graph.py`) is built from `inspect.getsource` + AST parsing of tail
  `self.next(...)` calls; a step with an `inputs` argument is a join, matching Metaflow's model.

## Behavior comparisons and known deviations from Metaflow 2.19.41

Verified by the oracle suite (see `docs/JOURNAL.md` findings F14–F26):

- **Aligned behavior:** graph/linter rules; `merge_artifacts` semantics; foreach ordering and join
  `inputs` (including branch `.index`/`.input`/`foreach_stack()`); `self.name` equals the flow class
  name and is persisted as the `name` artifact; `@retry(times=N)` performs up to N retries after the
  initial attempt (1+N attempts total); `@catch` sets its `var` to an exception wrapper on failure and
  `None` on success, and caught tasks report `successful=False, finished=True` in the Client API while
  the run succeeds; failed tasks persist partial artifacts and report `finished=False` with a
  `finished_at`; failed runs report `finished=False` and `finished_at=None`; Client constructors raise
  `MetaflowNotFound` for missing objects while bracket lookups raise `KeyError`; `Flow.parent is
  None`; `Flow.runs()` is newest-first; boolean parameters require an explicit value
  (`--flag true|false`); decorators use `@retry`/`@catch` above `@step` in fixtures (mini also
  accepts the reverse order as an extension); `resume` creates a new run id, clones successful tasks
  (with new task ids), and re-executes failed/unfinished work.
- **Intentional differences:** run ids are sequential (`1`, `2`, …) instead of timestamps; task ids are
  zero-padded per run (`00001`, …); datastore layout (`blobs/`, `runs/<id>/steps/...`) differs from
  Metaflow's `.metaflow/<flow>/<run>/<step>/<task_id>` layout; step iteration is sorted
  deterministically (Metaflow's local provider order can vary); CLI usage errors exit `1` (Click exits
  `2`); log format differs; `CaughtException` replaces `MetaflowExceptionWrapper` (same truthiness and
  non-empty `str`); `Task.exception` returns our error dict instead of an exception wrapper;
  `Run.origin_pathspec` is `None` for normal runs (Metaflow returns `"Flow/None"`) and the origin
  pathspec for resumed runs; `@catch` fallback is recorded in the same task record's `attempts` list
  instead of a separate internal attempt record; `Parameter` attributes named `name` are rejected
  (Metaflow silently exposes the flow name); collection properties (`flow.runs`, `run.steps`,
  `step.tasks`) are callable lists so both `run.steps` and `run.steps()` work; extra convenience
  attributes exist (`Run.parameters`, `Task.attempts`, `Step.name`, `Task.step_name`, …).
- **Security:** artifacts are pickled and unpickled by workers and the Client API. Only run flows and
  inspect stores you trust; subprocess isolation is for semantics and crash containment, not a
  security sandbox. The parent scheduler never unpickles user artifacts.

## Project layout

```
mini_metaflow/     package (flowspec, graph, runtime, worker, datastore, cli, client, ...)
examples/          runnable demo flows
tests/unit/        fast unit tests
tests/integration/ CLI end-to-end tests
tests/oracle/      differential harness + probe + parity tests
tests/fixtures/    shared flows runnable under both engines
tools/             setup_oracle.sh
docs/              JOURNAL.md (research log), DESIGN.md, evidence/
```
