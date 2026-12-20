"""Local runtime: event-loop scheduler executing every task in a worker subprocess."""

import concurrent.futures
import heapq
import inspect
import itertools
import os
import subprocess
import sys
import time
import traceback
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path

from . import __version__
from .datastore import LocalDataStore, atomic_write_json, now_iso, read_json
from .exceptions import CommandException, MetaflowException, ParameterError
from .graph import FlowGraph


@dataclass
class TaskDescriptor:
    step_name: str
    context: tuple = ()
    parent_artifacts: dict = field(default_factory=dict)
    join_inputs: object = None
    foreach_stack: list = field(default_factory=list)
    task_id: object = None
    created_at: object = None
    attempts_made: int = 0
    attempt_records: list = field(default_factory=list)

    @property
    def key(self):
        return (
            self.step_name,
            tuple(entry["index"] for entry in self.foreach_stack),
        )


class LocalRuntime:
    """Runs and resumes a FlowSpec locally using isolated worker subprocesses."""

    def __init__(
        self,
        flow_cls,
        graph=None,
        store=None,
        max_workers=None,
        flow_file=None,
        echo=None,
    ):
        self.flow_cls = flow_cls
        self.flow_name = flow_cls.__name__
        self.graph = graph or FlowGraph(flow_cls)
        self.graph.assert_valid()
        self.store = store or LocalDataStore()
        if max_workers is None:
            max_workers = max(1, min(16, os.cpu_count() or 1))
        if isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers < 1:
            raise CommandException("--max-workers must be a positive integer")
        self.max_workers = max_workers
        if flow_file is None:
            try:
                flow_file = inspect.getsourcefile(flow_cls) or inspect.getfile(flow_cls)
            except (TypeError, OSError):
                flow_file = None
        if not flow_file:
            raise MetaflowException(
                "Cannot determine the flow source file for %s" % self.flow_name
            )
        self.flow_file = str(Path(flow_file).resolve())
        self.echo = echo or self._default_echo
        self._reset_state()

    @staticmethod
    def _default_echo(line):
        print(line, flush=True)

    def _reset_state(self):
        self.run_id = None
        self.parameters = {}
        self.origin_run_id = None
        self.clone_map = {}
        self.task_counter = 0
        self.failed = None
        self.end_task_id = None
        self._known_keys = set()
        self._split_instances = {}
        self._accumulators = {}
        self._ready = deque()
        self._retry_heap = []
        self._seq = itertools.count()

    # -- public entry points ----------------------------------------------

    def run(self, parameters=None):
        parameters = dict(parameters or {})
        self._reset_state()
        run_meta = {
            "flow_name": self.flow_name,
            "flow_class": self.flow_cls.__name__,
            "flow_file": self.flow_file,
            "status": "running",
            "created_at": now_iso(),
            "finished_at": None,
            "parameters": parameters,
            "resumed_from": None,
            "end_task_id": None,
            "end_step_name": self.graph.end_step,
            "mini_metaflow_version": __version__,
        }
        run_id = self.store.create_run(self.flow_name, run_meta)
        return self._execute_run(
            run_id, parameters, origin_run_id=None, clone_map={}, resumed_from=None
        )

    def resume(self, origin_run_id=None, max_workers=None):
        if max_workers is not None:
            if (
                isinstance(max_workers, bool)
                or not isinstance(max_workers, int)
                or max_workers < 1
            ):
                raise CommandException("--max-workers must be a positive integer")
            self.max_workers = max_workers
        self._reset_state()
        if origin_run_id is None:
            origin_run_id = self.store.read_latest_run(self.flow_name)
        if origin_run_id is None:
            raise CommandException(
                "No previous run found for flow %s; nothing to resume"
                % self.flow_name
            )
        origin = self.store.load_run(self.flow_name, str(origin_run_id))
        origin_params = origin.get("parameters") or {}
        resolved = {}
        for attr, param in self.flow_cls._parameters_dict.items():
            if attr in origin_params:
                resolved[attr] = param.coerce(origin_params[attr])
            else:
                resolved[attr] = param.resolve(provided=False)

        clone_map = {}
        for task in self.store.list_tasks(self.flow_name, str(origin_run_id)):
            if task.get("status") != "successful":
                continue
            step = task.get("step_name")
            if step not in self.graph.nodes:
                continue
            node = self.graph.nodes[step]
            if not node.is_end and not task.get("transition"):
                continue
            if task.get("artifacts") is None:
                continue
            stack = task.get("foreach_stack") or []
            key = (step, tuple(entry.get("index") for entry in stack))
            clone_map[key] = task

        run_meta = {
            "flow_name": self.flow_name,
            "flow_class": self.flow_cls.__name__,
            "flow_file": self.flow_file,
            "status": "running",
            "created_at": now_iso(),
            "finished_at": None,
            "parameters": resolved,
            "resumed_from": str(origin_run_id),
            "end_task_id": None,
            "end_step_name": self.graph.end_step,
            "mini_metaflow_version": __version__,
        }
        run_id = self.store.create_run(self.flow_name, run_meta)
        return self._execute_run(
            run_id,
            resolved,
            origin_run_id=str(origin_run_id),
            clone_map=clone_map,
            resumed_from=str(origin_run_id),
        )

    # -- scheduler ---------------------------------------------------------

    def _next_task_id(self):
        self.task_counter += 1
        return "%05d" % self.task_counter

    def _enqueue(self, desc):
        key = desc.key
        if key in self._known_keys:
            self._transition_fail(
                None,
                "Task %r (%s) was scheduled more than once" % (key, desc.step_name),
            )
            return
        self._known_keys.add(key)
        self._ready.append(desc)

    def _execute_run(self, run_id, parameters, origin_run_id, clone_map, resumed_from):
        self.run_id = run_id
        self.parameters = parameters
        self.origin_run_id = origin_run_id
        self.clone_map = clone_map
        started_monotonic = time.monotonic()
        self.echo("Run %s (run_id=%s) started" % (self.flow_name, run_id))
        if resumed_from:
            self.echo("Resuming from run_id=%s" % (resumed_from,))

        start_desc = TaskDescriptor(step_name=self.graph.start_step)
        self._enqueue(start_desc)

        future_to_info = {}
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=self.max_workers
        ) as pool:
            while self._ready or self._retry_heap or future_to_info:
                now = time.monotonic()
                while self._retry_heap and self._retry_heap[0][0] <= now:
                    _, _, desc = heapq.heappop(self._retry_heap)
                    self._ready.append(desc)

                while (
                    self.failed is None
                    and self._ready
                    and len(future_to_info) < self.max_workers
                ):
                    desc = self._ready.popleft()
                    if (
                        desc.task_id is None
                        and desc.attempts_made == 0
                        and desc.key in self.clone_map
                    ):
                        if self._try_clone(desc):
                            continue
                    if desc.task_id is None:
                        desc.task_id = self._next_task_id()
                        desc.created_at = now_iso()
                    node = self.graph.nodes[desc.step_name]
                    desc.attempts_made += 1
                    attempt = desc.attempts_made
                    self._write_running_meta(desc)
                    spec = self._base_spec(desc, node, attempt)
                    started_at = now_iso()
                    fut = pool.submit(self._invoke_worker, desc, node, attempt, spec)
                    future_to_info[fut] = {
                        "desc": desc,
                        "attempt": attempt,
                        "started_at": started_at,
                    }

                if self.failed is not None and not future_to_info:
                    break
                if future_to_info:
                    timeout = None
                    if self._retry_heap:
                        timeout = max(0.0, self._retry_heap[0][0] - time.monotonic())
                    done, _ = concurrent.futures.wait(
                        list(future_to_info.keys()),
                        timeout=timeout,
                        return_when=concurrent.futures.FIRST_COMPLETED,
                    )
                    for fut in done:
                        info = future_to_info.pop(fut)
                        try:
                            result = fut.result()
                        except Exception as exc:
                            result = {
                                "status": "failed",
                                "error": {
                                    "type": type(exc).__name__,
                                    "message": str(exc),
                                    "traceback": traceback.format_exc(),
                                },
                            }
                        self._handle_attempt_done(
                            info["desc"], info["attempt"], info["started_at"], result
                        )
                elif self._retry_heap and not self._ready:
                    delay = self._retry_heap[0][0] - time.monotonic()
                    if delay > 0:
                        time.sleep(min(delay, 0.5))

        finished_at = now_iso()
        if self.failed is not None:
            status = "failed"
        elif self.end_task_id is not None:
            status = "successful"
        else:
            status = "failed"
            self.failed = {
                "step": None,
                "task_id": None,
                "error": {
                    "type": "RuntimeError",
                    "message": "Run ended without completing the end step",
                    "traceback": "",
                },
            }
        updates = {
            "status": status,
            "finished_at": finished_at,
            "end_task_id": self.end_task_id,
            "end_step_name": self.graph.end_step,
        }
        if self.failed is not None:
            updates["error"] = self.failed
        self.store.update_run(self.flow_name, run_id, updates)
        elapsed = time.monotonic() - started_monotonic
        if status == "successful":
            self.echo(
                "Workflow succeeded. (run_id=%s, %.2fs)" % (run_id, elapsed)
            )
        else:
            failed = self.failed or {}
            error = failed.get("error") or {}
            self.echo(
                "Workflow failed. Step %s (task-id %s) failed: %s: %s"
                % (
                    failed.get("step"),
                    failed.get("task_id"),
                    error.get("type", "Error"),
                    error.get("message", ""),
                )
            )
        return {
            "run_id": run_id,
            "status": status,
            "end_task_id": self.end_task_id,
            "failed": self.failed,
        }

    # -- specs and worker invocation --------------------------------------

    def _base_spec(self, desc, node, attempt):
        return {
            "flow_file": self.flow_file,
            "flow_class": self.flow_cls.__name__,
            "flow_name": self.flow_name,
            "run_id": self.run_id,
            "step_name": desc.step_name,
            "task_id": desc.task_id,
            "attempt": attempt,
            "retry_count": attempt - 1,
            "origin_run_id": self.origin_run_id,
            "datastore_root": str(self.store.root.resolve()),
            "parameters": self.parameters,
            "artifacts": desc.parent_artifacts or {},
            "join_inputs": desc.join_inputs,
            "foreach_stack": desc.foreach_stack,
            "node_kind": node.kind,
            "is_end": bool(node.is_end),
            "is_join": bool(desc.join_inputs is not None),
            "catch_var": node.catch_spec.get("var") if node.catch_spec else None,
            "valid_steps": sorted(self.graph.nodes),
        }

    def _invoke_worker(self, desc, node, attempt, spec):
        run_tmp = self.store.run_tmp_dir(self.flow_name, self.run_id)
        base = "task-%s-attempt%d" % (desc.task_id, attempt)
        spec_path = run_tmp / (base + ".spec.json")
        result_path = run_tmp / (base + ".result.json")
        if result_path.exists():
            result_path.unlink()
        atomic_write_json(spec_path, spec)
        log_path = self.store.log_path(
            self.flow_name, self.run_id, desc.step_name, desc.task_id, attempt
        )
        log_path.parent.mkdir(parents=True, exist_ok=True)
        prefix = "[%s/%s/%s] " % (self.run_id, desc.step_name, desc.task_id)
        cmd = [
            sys.executable,
            "-m",
            "mini_metaflow.worker",
            "--spec",
            str(spec_path),
            "--result",
            str(result_path),
        ]
        env = os.environ.copy()
        pkg_parent = str(Path(__file__).resolve().parent.parent)
        existing_pp = env.get("PYTHONPATH")
        env["PYTHONPATH"] = (
            pkg_parent + (os.pathsep + existing_pp if existing_pp else "")
        )
        returncode = None
        with open(log_path, "w", encoding="utf-8") as log_file:
            try:
                proc = subprocess.Popen(
                    cmd,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    bufsize=1,
                    env=env,
                )
                for line in proc.stdout:
                    line = line.rstrip("\n")
                    prefixed = prefix + line
                    log_file.write(prefixed + "\n")
                    log_file.flush()
                    self.echo(prefixed)
                returncode = proc.wait()
            except Exception as exc:
                msg = "Failed to launch worker: %s: %s" % (type(exc).__name__, exc)
                prefixed = prefix + msg
                log_file.write(prefixed + "\n")
                self.echo(prefixed)
                self._cleanup(spec_path, result_path)
                return {
                    "status": "failed",
                    "error": {
                        "type": "WorkerLaunchError",
                        "message": msg,
                        "traceback": traceback.format_exc(),
                    },
                }
        result = None
        if result_path.exists():
            try:
                result = read_json(result_path)
            except Exception as exc:
                self.echo(
                    prefix
                    + "Could not read worker result: %s: %s"
                    % (type(exc).__name__, exc)
                )
        self._cleanup(spec_path, result_path)
        if result is None:
            tail = ""
            try:
                tail = log_path.read_text(encoding="utf-8")[-2000:]
            except OSError:
                pass
            return {
                "status": "failed",
                "error": {
                    "type": "WorkerError",
                    "message": "Worker exited with code %s without a result file"
                    % (returncode,),
                    "traceback": tail,
                },
            }
        if returncode not in (0, None) and result.get("status") == "success":
            return {
                "status": "failed",
                "error": {
                    "type": "WorkerError",
                    "message": "Worker exited with nonzero code %s" % (returncode,),
                    "traceback": "",
                },
            }
        return result

    @staticmethod
    def _cleanup(*paths):
        for path in paths:
            try:
                path.unlink()
            except OSError:
                pass

    # -- attempt handling --------------------------------------------------

    def _handle_attempt_done(self, desc, attempt, started_at, result):
        node = self.graph.nodes[desc.step_name]
        finished_at = now_iso()
        status = result.get("status")
        if status == "failed":
            error = result.get("error") or {
                "type": "WorkerError",
                "message": "Unknown worker failure",
                "traceback": "",
            }
            desc.attempt_records.append(
                {
                    "attempt": attempt,
                    "status": "failed",
                    "caught": False,
                    "error": error,
                    "started_at": started_at,
                    "finished_at": finished_at,
                }
            )
            retry_spec = node.retry_spec
            max_retries = retry_spec["times"] if retry_spec else 0
            if attempt <= max_retries:
                delay = float(retry_spec["minutes_between_retries"]) * 60.0
                self.echo(
                    "[%s/%s/%s] Attempt %d failed (%s: %s); retrying (%d/%d) in %gs"
                    % (
                        self.run_id,
                        desc.step_name,
                        desc.task_id,
                        attempt,
                        error.get("type"),
                        error.get("message"),
                        attempt,
                        max_retries,
                        delay,
                    )
                )
                self._write_running_meta(desc)
                heapq.heappush(
                    self._retry_heap,
                    (time.monotonic() + delay, next(self._seq), desc),
                )
                return
            if node.catch_spec is not None:
                self.echo(
                    "[%s/%s/%s] Attempt %d failed (%s: %s); @catch handling"
                    % (
                        self.run_id,
                        desc.step_name,
                        desc.task_id,
                        attempt,
                        error.get("type"),
                        error.get("message"),
                    )
                )
                fallback = self._run_catch_fallback(desc, node, attempt, error)
                fb_now = now_iso()
                if fallback.get("status") == "success":
                    desc.attempt_records.append(
                        {
                            "attempt": attempt + 1,
                            "status": "successful",
                            "caught": True,
                            "error": None,
                            "started_at": fb_now,
                            "finished_at": fb_now,
                        }
                    )
                    self._finish_task_success(
                        desc, node, fallback, caught_error=error
                    )
                    if self.failed is None:
                        self._route_success(desc, node, fallback)
                else:
                    fb_error = fallback.get("error") or error
                    desc.attempt_records.append(
                        {
                            "attempt": attempt + 1,
                            "status": "failed",
                            "caught": False,
                            "error": fb_error,
                            "started_at": fb_now,
                            "finished_at": now_iso(),
                        }
                    )
                    self._finish_task_failed(
                        desc, desc.step_name, fb_error, fallback.get("artifacts")
                    )
                    self._fail_run(desc, fb_error)
                return
            self._finish_task_failed(
                desc, desc.step_name, error, result.get("artifacts")
            )
            self._fail_run(desc, error)
            return

        # Success
        caught_error = result.get("caught_error") if result.get("caught") else None
        desc.attempt_records.append(
            {
                "attempt": attempt,
                "status": "successful",
                "caught": bool(result.get("caught")),
                "error": None,
                "started_at": started_at,
                "finished_at": finished_at,
            }
        )
        self._finish_task_success(desc, node, result, caught_error=caught_error)
        if self.failed is None:
            self._route_success(desc, node, result)

    def _run_catch_fallback(self, desc, node, attempt, error):
        fallback_attempt = attempt + 1
        spec = self._base_spec(desc, node, fallback_attempt)
        spec.update(
            {
                "mode": "catch_fallback",
                "error": error,
                "catch_var": node.catch_spec.get("var"),
                "print_exception": node.catch_spec.get("print_exception", True),
                "catch_out_funcs": list(node.out_funcs),
                "catch_kind": node.kind,
                "artifacts": desc.parent_artifacts or {},
            }
        )
        result = self._invoke_worker(desc, node, fallback_attempt, spec)
        if result.get("status") == "success":
            result = dict(result)
            result["caught_error"] = error
        return result

    # -- metadata writing --------------------------------------------------

    def _task_meta_base(self, desc):
        node = self.graph.nodes[desc.step_name]
        return {
            "flow_name": self.flow_name,
            "run_id": self.run_id,
            "step_name": desc.step_name,
            "task_id": desc.task_id,
            "status": "running",
            "foreach_stack": desc.foreach_stack,
            "foreach_indices": [e["index"] for e in desc.foreach_stack],
            "artifacts": {},
            "transition": None,
            "foreach_items": None,
            "foreach_size": None,
            "caught": False,
            "error": None,
            "attempts": desc.attempt_records,
            "created_at": desc.created_at or now_iso(),
            "finished_at": None,
            "reused_from": None,
        }

    def _write_running_meta(self, desc):
        meta = self._task_meta_base(desc)
        self.store.write_task(
            self.flow_name, self.run_id, desc.step_name, desc.task_id, meta
        )

    def _finish_task_success(
        self, desc, node, result, caught_error=None, reused_from=None
    ):
        meta = self._task_meta_base(desc)
        meta.update(
            {
                "status": "successful",
                "artifacts": result.get("artifacts") or {},
                "transition": result.get("transition"),
                "foreach_items": result.get("foreach_items"),
                "foreach_size": result.get("foreach_size"),
                "caught": bool(result.get("caught")),
                "error": caught_error if result.get("caught") else None,
                "finished_at": now_iso(),
                "reused_from": reused_from,
            }
        )
        self.store.write_task(
            self.flow_name, self.run_id, desc.step_name, desc.task_id, meta
        )

    def _finish_task_failed(self, desc, step_name, error, artifacts=None):
        meta = self._task_meta_base(desc)
        meta.update(
            {
                "status": "failed",
                "artifacts": artifacts or {},
                "transition": None,
                "error": error,
                "finished_at": now_iso(),
            }
        )
        self.store.write_task(
            self.flow_name, self.run_id, desc.step_name, desc.task_id, meta
        )

    def _fail_run(self, desc, error):
        if self.failed is not None:
            return
        self.failed = {
            "step": desc.step_name if desc is not None else None,
            "task_id": desc.task_id if desc is not None else None,
            "error": error,
        }
        self._ready.clear()
        self._retry_heap.clear()

    def _transition_fail(self, desc, message):
        error = {
            "type": "RuntimeError",
            "message": message,
            "traceback": "",
        }
        self._fail_run(desc, error)

    # -- routing -----------------------------------------------------------

    def _try_clone(self, desc):
        origin_task = self.clone_map.pop(desc.key, None)
        if origin_task is None:
            return False
        artifacts = origin_task.get("artifacts") or {}
        for name, meta in artifacts.items():
            sha = meta["sha"] if isinstance(meta, dict) else meta
            if not self.store.has_blob(self.flow_name, sha):
                self.echo(
                    "Cannot reuse task %s from run %s: missing blob for %r; "
                    "re-running instead"
                    % (
                        desc.step_name,
                        origin_task.get("run_id"),
                        name,
                    )
                )
                return False
        desc.task_id = self._next_task_id()
        desc.created_at = now_iso()
        now = now_iso()
        reused_from = {
            "run_id": origin_task.get("run_id"),
            "step_name": origin_task.get("step_name"),
            "task_id": origin_task.get("task_id"),
        }
        desc.attempt_records.append(
            {
                "attempt": 1,
                "status": "successful",
                "caught": bool(origin_task.get("caught")),
                "error": None,
                "started_at": now,
                "finished_at": now,
                "reused": True,
            }
        )
        result = {
            "status": "success",
            "artifacts": artifacts,
            "transition": origin_task.get("transition"),
            "foreach_items": origin_task.get("foreach_items"),
            "foreach_size": origin_task.get("foreach_size"),
            "caught": bool(origin_task.get("caught")),
        }
        node = self.graph.nodes[desc.step_name]
        caught_error = origin_task.get("error") if result["caught"] else None
        self._finish_task_success(
            desc, node, result, caught_error=caught_error, reused_from=reused_from
        )
        self.echo(
            "[%s/%s/%s] Task reused from run_id=%s task %s/%s"
            % (
                self.run_id,
                desc.step_name,
                desc.task_id,
                reused_from["run_id"],
                reused_from["step_name"],
                reused_from["task_id"],
            )
        )
        if self.failed is None:
            self._route_success(desc, node, result)
        return True

    def _route_success(self, desc, node, result):
        if node.is_end:
            self.end_task_id = desc.task_id
            return
        transition = result.get("transition")
        if not transition:
            self._transition_fail(
                desc,
                "Step %r succeeded without transition metadata" % desc.step_name,
            )
            return
        kind = transition.get("kind")
        targets = list(transition.get("targets") or [])

        if node.kind == "linear":
            if kind != "linear" or len(targets) != 1:
                self._transition_fail(desc, "Invalid linear transition metadata")
                return
            if targets[0] != node.out_funcs[0]:
                self._transition_fail(
                    desc,
                    "Step %r transitioned to %r but graph expects %r"
                    % (desc.step_name, targets[0], node.out_funcs[0]),
                )
                return
            self._route_to_target(desc, targets[0], result)
            return

        if node.kind == "join":
            if kind != "linear" or len(targets) != 1:
                self._transition_fail(desc, "Invalid join-step transition metadata")
                return
            if targets[0] != node.out_funcs[0]:
                self._transition_fail(
                    desc,
                    "Join step %r transitioned to %r but graph expects %r"
                    % (desc.step_name, targets[0], node.out_funcs[0]),
                )
                return
            self._route_to_target(desc, targets[0], result)
            return

        if node.kind == "split":
            if kind != "split" or targets != list(node.out_funcs):
                self._transition_fail(
                    desc,
                    "Invalid static branch transition metadata for step %r"
                    % desc.step_name,
                )
                return
            split_step = desc.step_name
            split_id = desc.task_id
            key = (split_step, split_id)
            self._split_instances[key] = {
                "expected": list(node.out_funcs),
                "is_foreach": False,
            }
            for target in node.out_funcs:
                child_ctx = desc.context + ((split_step, split_id, target),)
                child = TaskDescriptor(
                    step_name=target,
                    context=child_ctx,
                    parent_artifacts=result.get("artifacts") or {},
                    foreach_stack=[dict(e) for e in desc.foreach_stack],
                )
                self._enqueue(child)
            return

        if node.kind == "foreach":
            if kind != "foreach" or len(targets) != 1 or targets[0] != node.out_funcs[0]:
                self._transition_fail(
                    desc,
                    "Invalid foreach transition metadata for step %r"
                    % desc.step_name,
                )
                return
            items = result.get("foreach_items") or []
            size = result.get("foreach_size")
            if not items or size != len(items):
                self._transition_fail(
                    desc,
                    "Foreach split step %r returned no/invalid foreach items"
                    % desc.step_name,
                )
                return
            split_step = desc.step_name
            split_id = desc.task_id
            key = (split_step, split_id)
            indices = [item["index"] for item in items]
            self._split_instances[key] = {
                "expected": list(indices),
                "is_foreach": True,
            }
            target = node.out_funcs[0]
            for item in items:
                idx = item["index"]
                child_stack = [dict(e) for e in desc.foreach_stack] + [
                    {
                        "index": idx,
                        "size": size,
                        "input_sha": item["input_sha"],
                    }
                ]
                child_ctx = desc.context + ((split_step, split_id, idx),)
                child = TaskDescriptor(
                    step_name=target,
                    context=child_ctx,
                    parent_artifacts=result.get("artifacts") or {},
                    foreach_stack=child_stack,
                )
                self._enqueue(child)
            return

        if node.kind == "split-switch":
            if kind != "switch" or len(targets) != 1:
                self._transition_fail(
                    desc, "Invalid switch transition metadata for step %r" % desc.step_name
                )
                return
            if targets[0] not in node.switch_cases.values():
                self._transition_fail(
                    desc,
                    "Switch step %r chose %r which is not a case target"
                    % (desc.step_name, targets[0]),
                )
                return
            self._route_to_target(desc, targets[0], result)
            return

        self._transition_fail(
            desc, "Step %r has unsupported graph kind %r" % (desc.step_name, node.kind)
        )

    def _route_to_target(self, desc, target_step, result):
        target_node = self.graph.nodes.get(target_step)
        if target_node is None:
            self._transition_fail(desc, "Unknown target step %r" % (target_step,))
            return
        if target_node.kind == "join":
            matching_split = target_node.matching_split
            if not desc.context or desc.context[-1][0] != matching_split:
                self._transition_fail(
                    desc,
                    "Task %r reached join step %r without matching split context"
                    % (desc.key, target_step),
                )
                return
            split_step, split_id, branch_id = desc.context[-1]
            acc_key = (split_step, split_id)
            info = self._split_instances.get(acc_key)
            if info is None:
                self._transition_fail(
                    desc, "Missing split accumulator for %r" % (acc_key,)
                )
                return
            acc = self._accumulators.setdefault(acc_key, {})
            if branch_id in acc:
                self._transition_fail(
                    desc,
                    "Duplicate branch input %r for join step %r"
                    % (branch_id, target_step),
                )
                return
            acc[branch_id] = {
                "step_name": desc.step_name,
                "artifacts": result.get("artifacts") or {},
                "foreach_stack": [dict(e) for e in desc.foreach_stack],
                "branch_id": branch_id,
            }
            if set(acc.keys()) != set(info["expected"]):
                return
            ordered = [acc[b] for b in info["expected"]]
            del self._accumulators[acc_key]
            del self._split_instances[acc_key]
            join_stack = [dict(e) for e in ordered[0]["foreach_stack"]]
            if info["is_foreach"]:
                join_stack = join_stack[:-1]
            join_ctx = desc.context[:-1]
            join_inputs = [
                {
                    "step_name": item["step_name"],
                    "artifacts": item["artifacts"],
                    "foreach_stack": item["foreach_stack"],
                }
                for item in ordered
            ]
            join_desc = TaskDescriptor(
                step_name=target_step,
                context=join_ctx,
                parent_artifacts={},
                join_inputs=join_inputs,
                foreach_stack=join_stack,
            )
            self._enqueue(join_desc)
            return
        child = TaskDescriptor(
            step_name=target_step,
            context=desc.context,
            parent_artifacts=result.get("artifacts") or {},
            foreach_stack=[dict(e) for e in desc.foreach_stack],
        )
        self._enqueue(child)
