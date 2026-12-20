# mini-metaflow Design

This document describes the architecture, data formats, and semantics of `mini_metaflow`. For the
research trail and oracle-verified behavior, see [`JOURNAL.md`](JOURNAL.md); for user-facing usage,
see [`../README.md`](../README.md).

## Goals

1. Reimplement Metaflow's local execution model faithfully enough that the same fixture flows produce
   equivalent results, artifact data, and Client API semantics under `mini_metaflow` and real
   Metaflow 2.19.41.
2. Keep the runtime small and dependency-free (Python stdlib only), with explicit error handling and a
   parent scheduler that never unpickles user data.
3. Keep every design decision and test result recorded in `JOURNAL.md`.

## Modules

| Module | Responsibility |
|---|---|
| `parameters.py` | `Parameter`, `JSONType`, type inference/coercion, reserved CLI names, `parse_parameter_values`. |
| `decorators.py` | `@step(start=False, end=False)`, `@retry(times=3, minutes_between_retries=2)`, `@catch(var=None, print_exception=True)` metadata/validation. |
| `graph.py` | `FlowGraph` / `DAGNode`: AST parse of tail `self.next(...)`, node kinds, start/end detection, split-stack matching joins, topological order, linter, `show_text()`. |
| `flowspec.py` | `FlowSpecMeta` (collects steps/parameters, wraps Parameters in read-only descriptors), `FlowSpec` (`next()`, `input`, `index`, `foreach_stack()`, `merge_artifacts()`), `Inputs`, `Branch`, artifact capture. |
| `current.py` | `current` singleton backed by a `ContextVar`, bound by the worker via `running_context()`. |
| `datastore.py` | `LocalDataStore`: content-addressed blobs, run/task JSON metadata, atomic writes, run-id allocation, path validation, `now_iso()`. |
| `worker.py` | Subprocess entry point: load flow file, execute one step, persist blobs, write a result JSON file. Handles normal, join, and `@catch` fallback modes. |
| `runtime.py` | `LocalRuntime`: event-loop scheduler + `ThreadPoolExecutor`, task descriptors, split/foreach/join accumulators, retry heap, catch fallback, resume cloning, logs. |
| `cli.py` | CLI invoked by `FlowSpec()`: `run`, `resume`, `show`, `check`, `dump`, `help`, `version`; parameter flag parsing; error reporting. |
| `client.py` | Read-only Client API over the datastore: `Metaflow`, `Flow`, `Run`, `Step`, `Task`, `DataArtifact`, `TaskArtifacts`, `_TaskData`, pathspec parsing. |
| `exceptions.py` | `MetaflowException` hierarchy and picklable `CaughtException` snapshot. |

## Flow DSL and static graph

- `FlowSpecMeta` collects `Parameter` class attributes and `@step` methods across the MRO. Parameter
  attributes are replaced by `_ParameterDescriptor` data descriptors: class access returns the
  `Parameter`; instance access returns the resolved value; assignment raises `AttributeError`.
  Parameter attribute names may not start with `_` or collide with FlowSpec API names
  (`next`, `input`, `index`, `foreach_stack`, `merge_artifacts`, `name`) or step names.
- Every task instance sets `name = cls.__name__` (matching Metaflow; persisted as the `name`
  artifact), then loads inherited artifacts as instance attributes (parameters come from the spec and
  are exposed through descriptors).
- `FlowGraph` inspects each step's source with `inspect.getsource` + `ast.parse`:
  - leading docstring is skipped; the last top-level statement must be `self.next(...)` for non-end
    steps (Metaflow requires a static tail transition even when code raises beforehand);
  - positional `self.<step>` args give linear (1) or static split (>1) transitions;
  - `foreach='artifact'` requires exactly one target;
  - a single dict positional plus `condition='artifact'` gives a switch (`split-switch`, >= 2 literal
    cases);
  - a step with two parameters (`self`, `inputs`) and one target is a `join`; joins cannot split,
    foreach, or switch in the same step;
  - start/end come from `start`/`end` names or `@step(start=True)` / `@step(end=True)` with conflict
    detection.
- DFS with a split stack assigns `matching_join`/`matching_split` and `branch_of` maps. Validation
  reports: missing/multiple/ambiguous start/end, reserved/invalid step names, argument counts,
  missing/invalid/unknown transitions, acyclic check, unreachable steps, steps that cannot reach end,
  unjoined splits, joins without splits, cross joins, missing branch inputs, switch constraints,
  empty foreach, conditional paths directly into joins, and `@catch` on foreach-split/switch steps.

## Datastore layout

Root resolution precedence: explicit `root`, `MINI_METAFLOW_DATASTORE_ROOT`, `./.metaflow` in the
current working directory.

```
.metaflow/<flow_name>/
  latest_run                                   # latest run id + newline
  blobs/<sha256>                               # pickle protocol 5 bytes, atomic tmp + os.replace
  runs/<run_id>/
    run.json                                   # run metadata
    steps/<step>/tasks/<task_id>.json          # task metadata
    logs/<step>_<task>_attempt<N>.log          # prefixed stdout+stderr per attempt
    tmp/                                       # transient worker spec/result JSON files
```

`run.json` fields: `flow_name`, `run_id`, `flow_class`, `flow_file`, `status`
(`running|successful|failed`), `created_at`, `finished_at`, `parameters`, `resumed_from`,
`end_task_id`, `end_step_name`, `mini_metaflow_version`, and on failure `error`
(`{step, task_id, error:{type, message, traceback}}`).

Task metadata fields: `flow_name`, `run_id`, `step_name`, `task_id`, `status`
(`running|successful|failed`), `foreach_stack` (list of `{index, size, input_sha}`),
`foreach_indices`, `artifacts` (`{name: {sha, size}}`), `transition` (result transition dict),
`foreach_items` (`[{index, input_sha}]`) and `foreach_size` for foreach splits, `caught`, `error`,
`attempts` (list of `{attempt, status, caught, error, started_at, finished_at, reused?}`),
`created_at`, `finished_at`, `reused_from` (`{run_id, step_name, task_id}` for cloned resume tasks).

- Run ids are allocated atomically per flow: sequential numeric strings (`1`, `2`, …); the run
  directory is claimed via `mkdir` so concurrent allocators cannot collide.
- Task ids are per-run zero-padded counters assigned by the parent (`00001`, …).
- Blob writes are content-addressed by sha256; identical pickled bytes are stored once and reused
  across tasks/runs. Parent runtime passes only hashes; workers/client unpickle.
- All JSON/text writes use a temporary file in the destination directory, `fsync`, and `os.replace`.

## Worker protocol

Invocation: `python -m mini_metaflow.worker --spec <spec.json> --result <result.json>`, launched by
the parent with the current `sys.executable`, flow cwd inherited, and the package parent directory
prepended to `PYTHONPATH`.

Normal spec fields: `flow_file`, `flow_class`, `flow_name`, `run_id`, `step_name`, `task_id`,
`attempt`, `retry_count`, `origin_run_id`, `datastore_root`, `parameters`, `artifacts`
(`{name: {sha,size}}`), `join_inputs` (list of `{step_name, artifacts, foreach_stack}` or `null`),
`foreach_stack`, `node_kind`, `is_end`, `is_join`, `catch_var`, `valid_steps`.

Catch-fallback spec adds `mode="catch_fallback"`, `error`, `print_exception`, `catch_out_funcs`,
`catch_kind`. The worker loads base artifacts, sets `catch_var` to a `CaughtException` snapshot (if
configured), optionally prints the stored traceback, derives a linear/split transition from
`catch_out_funcs`, persists artifacts, and marks the result success (`caught: true`).

Worker execution:

1. Import the flow file with `importlib.util.spec_from_file_location` (module name != `__main__`, so
   the flow script's entry guard does not run); add the flow file's directory to `sys.path`.
2. Load parameters, foreach input values, inherited artifact values, and join `Inputs`/`Branch`
   objects (branch foreach stacks are reconstructed with loaded entry values so `Branch.input`,
   `.index`, and `.foreach_stack()` work).
3. Build the `FlowSpec` instance via `cls._task_instance(...)`, bind `current` with a fresh `tempdir`,
   and call the step (`step(inputs)` for joins) inside `running_context`.
4. On a user exception: format the traceback, print to stderr, persist whatever artifacts exist on the
   instance (baseline `name`/params/inherited + partial attributes assigned before failure, matching
   Metaflow), and return a failed result carrying those artifact refs.
5. On success: set `catch_var` to `None` for `@catch` steps; require `self.next()` for non-end steps;
   for foreach transitions materialize the iterable (reject str/bytes/dict/empty; serialize each item
   as a blob and return index/sha pairs); persist captured artifacts (`parameters + public
   __dict__` except `_`-prefixed).
6. Write the result JSON atomically and exit `0` for success, `1` for failure.

Result JSON: `{status: "success"|"failed", artifacts: {name:{sha,size}}, transition: {...},
foreach_items, foreach_size, caught}` or `{status: "failed", error: {type,message,traceback},
artifacts?}`. The parent treats a missing result file, JSON error, or nonzero exit with a success
result as a `WorkerError`.

## Scheduler (`runtime.py`)

- `TaskDescriptor` fields: `step_name`, `context`, `parent_artifacts`, `join_inputs`, `foreach_stack`,
  `task_id`, `created_at`, `attempts_made`, `attempt_records`. Its deterministic key is
  `(step_name, tuple(foreach indices))`, used for duplicate protection and resume cloning.
- Context is a stack of `(split_step, split_id, branch_id)` where `split_id` is the task id of the
  splitting task; `branch_id` is the target step name for static splits or the index for foreach.
- Scheduling loop: a ready deque, a retry min-heap `(ready_at, seq, descriptor)`, and in-flight
  `ThreadPoolExecutor` futures bounded by `max_workers`. The loop launches ready tasks up to
  `max_workers`, waits for the next completion (or retry due time), and processes results on the
  main thread. On terminal failure it stops launching new tasks, drains running tasks, and marks the
  run failed.
- Routing after a successful task:
  - `linear` / `join`: validate the transition target equals `node.out_funcs[0]`; route to target.
  - `split`: register split instance with expected branch ids = `out_funcs`; enqueue one child per
    target with context extended and parent artifacts.
  - `foreach`: register expected ids = item indices; enqueue one child per item, extending
    `foreach_stack` with `{index, size, input_sha}` and context with the index. Join foreach stack
    pops the last entry.
  - `split-switch`: validate chosen target is a case value; route linearly without pushing context.
  - Routing into a join step looks up the matching split from the top context entry and records the
    branch output under `branch_id`. When all expected branches are present, a join `TaskDescriptor`
    is spawned with ordered `inputs` (static branch order or foreach index order) and the popped
    context; join foreach stack drops the last entry only for foreach splits.
- Retries: `@retry(times=N)` allows N retries after the initial attempt. A failed attempt is recorded;
  if attempts made <= N the descriptor is re-queued after `minutes_between_retries * 60` seconds.
  After exhaustion, `@catch` triggers a synchronous catch-fallback worker invocation; its result is
  recorded as an extra attempt and routed as success.
- Logs: each worker invocation streams stdout/stderr through the parent, prefixed
  `[run_id/step/task_id] `, echoed to stdout and saved to `logs/<step>_<task>_attempt<N>.log`.
- Run finalization: status is `successful` only if the end task completed and nothing failed;
  `run.json` is updated with status, `finished_at`, `end_task_id`, `end_step_name`, and optional
  `error`.

### Resume

`resume` chooses `--origin-run-id` or falls back to the flow's latest run; it inherits/resolves
parameters from the origin run against current parameter definitions, loads successful origin tasks
keyed by `(step_name, foreach indices)` that have complete artifacts/transitions, creates a new run
with `resumed_from`, and runs the scheduler with that clone map. When a descriptor matches a clone,
the parent validates blobs exist, allocates a new task id, writes a new task record pointing at the
same artifact hashes with `reused_from`, logs the reuse, and routes the cloned result using the
current graph. Failed/unreached tasks execute normally. The end-to-end test confirms a successful
branch is not re-executed (marker file) while the failed branch reruns.

## Client API (`client.py`)

- Every object has `pathspec`, `path_components`, `created_at`, and `parent` where applicable.
  Constructors accept pathspec strings (`FlowName`, `FlowName/1`, `FlowName/1/step`,
  `FlowName/1/step/00001`, `FlowName/1/step/00001/artifact`); missing objects raise `MetaflowNotFound`
  at construction, while bracket lookups raise `KeyError`. Malformed pathspecs raise
  `MetaflowException`.
- `Metaflow.flows` lists flows in the store.
- `Flow`: `runs` (callable list; newest-first), `latest_run`, `latest_successful_run`, `created_at`
  (earliest run creation), `parent is None`, iteration/indexing by run id.
- `Run`: `successful`, `finished` (true only for successful runs, matching Metaflow local metadata),
  `finished_at` (`None` unless successful), `created_at`, `steps` (callable list sorted by name),
  `end_task`, `data` (end task data container), `origin_pathspec` (`None` normal, origin pathspec for
  resumed runs), `parameters` (mini extension), iterator/indexing by step name.
- `Step`: `id` (step name), `name`/`step_name` (aliases), `tasks` (callable list ordered by task id),
  `task` (first task), `finished_at` (latest task `finished_at` when all have one), iteration/indexing.
- `Task`: `id`, `successful` (`status == successful` and not caught), `finished` (`status ==
  successful`, so caught tasks are finished while failed tasks are not), `finished_at`, `created_at`,
  `exception` (error dict for failed tasks, else `None`), `data` (attribute container with artifacts
  taking precedence over helper methods), `artifacts` (`TaskArtifacts` iterable of `DataArtifact` with
  attribute lookup), iterator/indexing by artifact name, `attempts` (mini extension).
- `DataArtifact`: `task`, `name`, `pathspec`, `sha`, `size`, `data` (lazily unpickled and cached).
- `_TaskData` and `TaskArtifacts` override `__getattribute__` so user artifacts named `items`, `keys`,
  etc. are returned instead of colliding convenience methods.

### Oracle-verified alignment and known deviations

Aligned: `self.name` artifact, `FlowSpec` parameter behavior, branch `.index`/`.input`/
`foreach_stack()`, `@retry` attempt counts, `@catch` client success/finished/failed-task semantics,
failed-task partial artifact persistence, failed-run `finished`/`finished_at` semantics, missing
object constructor vs lookup errors, `Flow.parent is None`, `Run.origin_pathspec` semantics, bool
parameter syntax (explicit value required), `resume` cloning and new run ids.

Known deviations (documented in README): sequential run ids vs timestamps; zero-padded task ids;
different datastore directory layout; deterministic sorted step order; CLI error exit code 1 vs 2;
log format; `CaughtException` vs `MetaflowExceptionWrapper`; `Task.exception` dict vs wrapper;
`Run.origin_pathspec` `None` vs `"Flow/None"` for normal runs; caught-task attempt storage; reserved
`name` Parameter attribute; callable list collections plus extra convenience attributes.

## Testing architecture

- Unit tests isolate pure components with temporary datastores and in-test flow classes.
- Integration tests invoke the real CLI via subprocess in fresh temporary working directories and
  inspect run/task JSON, logs, pickled blobs, and Client API objects.
- Oracle tests (`tests/oracle/`):
  - `conftest.py` discovers `.venv-oracle/bin/python` (or `MINI_METAFLOW_ORACLE_PYTHON`), verifies
    `import metaflow`, and skips with a recorded reason otherwise;
  - `parity.py` runs identical CLI scenarios in per-engine directories with a cleaned environment,
    compares CLI success/failure outcomes and normalized `probe.py` JSON; supports `{DIR}` env
    placeholders for marker/counter files and log comparisons;
  - `probe.py` imports `mini_metaflow` or `metaflow`, normalizes values to JSON, converts exception
    wrappers to a common marker, replaces engine-specific run ids in parent pathspecs, and checks
    lookup error type names, missing constructors, run ordering, step/task metadata, artifact names
    and values;
  - `test_parity.py` covers linear, params + required-parameter CLI failure, branch, foreach, nested
    foreach, switch (head/tails), merge include/conflict, failing flow, resume (marker reuse check),
    retry success/exhaustion, catch (fail/success), retry+catch, and client lookup errors.
- Evidence logs are written to `docs/evidence/` and summarized in `docs/JOURNAL.md`.

## Security and limitations

- Artifacts use `pickle`; worker and client unpickling assumes locally trusted `.metaflow` data.
- Subprocess isolation provides fresh state per task and process separation, not a sandbox.
- The parent scheduler handles only JSON metadata and blob hashes; foreach iterables are materialized
  and element blobs written inside the worker.
- No size limits, checkpointing, remote orchestration, or concurrent-writer metadata locking beyond
  atomic run-directory claiming and atomic file replacement.
