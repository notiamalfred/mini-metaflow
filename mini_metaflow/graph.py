"""Static flow graph built from a FlowSpec class via AST inspection.

Mirrors the behavioral model of Metaflow's graph:

* every ``@step`` method becomes a node;
* the tail ``self.next(...)`` call determines outgoing transitions and the
  structural kind: ``linear``, ``split`` (static branch), ``foreach``,
  ``split-switch`` (conditional), or ``join`` (a step taking ``inputs``);
* a DFS with a split stack matches every split with its join and validates
  split/join balance, reachability, acyclicity and naming rules.
"""

import ast
import inspect
import re
import textwrap

from .decorators import get_catch_spec, get_retry_spec, is_step_function
from .exceptions import FlowValidationError

_RESERVED_STEP_NAMES = frozenset({"name", "next", "input", "index", "cmd"})
_STEP_NAME_RE = re.compile(r"^[a-z][a-z0-9_]*$")


class DAGNode:
    """A step in the flow graph, including parsed transition metadata."""

    def __init__(self, name, func):
        self.name = name
        self.func = func
        self.doc = inspect.cleandoc(func.__doc__ or "")
        self.retry_spec = get_retry_spec(func)
        self.catch_spec = get_catch_spec(func)
        self.is_start_annotation = bool(getattr(func, "_mini_start", False))
        self.is_end_annotation = bool(getattr(func, "_mini_end", False))
        self.is_start = False
        self.is_end = False

        # signature
        self.arg_names = []
        self.num_args = 0
        self.signature_error = None
        try:
            sig = inspect.signature(func)
            self.arg_names = list(sig.parameters.keys())
            self.num_args = len(self.arg_names)
            if self.num_args == 0:
                self.signature_error = (
                    "Step *%s* is missing the 'self' argument." % self.name
                )
        except (TypeError, ValueError) as exc:
            self.signature_error = "Step *%s* has an unreadable signature: %s" % (
                self.name,
                exc,
            )

        # AST-derived fields
        self.kind = None  # linear | split | foreach | join | split-switch
        self.out_funcs = []
        self.in_funcs = set()
        self.has_tail_next = False
        self.invalid_tail_next = False
        self.tail_next_lineno = None
        self.foreach_param = None
        self.condition = None
        self.switch_cases = {}
        self.parse_errors = []
        self.source_file = None
        self.func_lineno = None

        # populated by graph traversal
        self.matching_join = None
        self.matching_split = None
        self.split_parents = []
        self.branch_of = {}

        self._parse()

    # -- parsing -----------------------------------------------------------

    def _target_name(self, arg_node, context):
        """Extract the step name from a ``self.<step>`` expression."""
        if (
            isinstance(arg_node, ast.Attribute)
            and isinstance(arg_node.value, ast.Name)
            and arg_node.value.id == "self"
        ):
            return arg_node.attr
        self.parse_errors.append(
            "Step *%s* specifies an invalid self.next() transition%s."
            % (self.name, (" in " + context) if context else "")
        )
        self.invalid_tail_next = True
        return None

    def _parse_switch_dict(self, dict_node):
        cases = {}
        targets = []
        ok = True
        for key_node, value_node in zip(dict_node.keys, dict_node.values):
            if key_node is None:
                self.parse_errors.append(
                    "Step *%s*: switch cases cannot use dictionary unpacking."
                    % self.name
                )
                ok = False
                continue
            try:
                key = ast.literal_eval(key_node)
            except (ValueError, SyntaxError):
                self.parse_errors.append(
                    "Step *%s*: switch case keys must be literal values."
                    % self.name
                )
                ok = False
                continue
            try:
                hash(key)
            except TypeError:
                self.parse_errors.append(
                    "Step *%s*: switch case key %r is not hashable."
                    % (self.name, key)
                )
                ok = False
                continue
            target = self._target_name(value_node, "in switch case")
            if target is None:
                ok = False
                continue
            cases[key] = target
            targets.append(target)
        return cases, targets, ok

    def _parse(self):
        try:
            source = inspect.getsource(self.func)
            source_file = inspect.getsourcefile(self.func)
            _, lineno = inspect.getsourcelines(self.func)
        except (OSError, TypeError) as exc:
            self.parse_errors.append(
                "Step *%s*: cannot read source for AST analysis: %s"
                % (self.name, exc)
            )
            return
        self.source_file = source_file
        self.func_lineno = lineno
        try:
            tree = ast.parse(textwrap.dedent(source))
            fn = tree.body[0]
        except (SyntaxError, IndexError) as exc:
            self.parse_errors.append(
                "Step *%s*: could not parse source: %s" % (self.name, exc)
            )
            return
        if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            self.parse_errors.append("Step *%s*: source is not a function" % self.name)
            return

        body = list(fn.body)
        if (
            body
            and isinstance(body[0], ast.Expr)
            and isinstance(body[0].value, ast.Constant)
            and isinstance(body[0].value.value, str)
        ):
            body = body[1:]
        if not body:
            return

        tail = body[-1]
        call = None
        if (
            isinstance(tail, ast.Expr)
            and isinstance(tail.value, ast.Call)
            and isinstance(tail.value.func, ast.Attribute)
            and tail.value.func.attr == "next"
            and isinstance(tail.value.func.value, ast.Name)
            and tail.value.func.value.id == "self"
        ):
            call = tail.value
        if call is None:
            return

        self.has_tail_next = True
        self.tail_next_lineno = lineno + tail.lineno - 1
        args = list(call.args)
        keywords = {}
        for kw in call.keywords:
            if kw.arg is None:
                self.parse_errors.append(
                    "Step *%s*: self.next() does not accept **kwargs." % self.name
                )
                self.invalid_tail_next = True
                continue
            keywords[kw.arg] = kw.value

        # Switch form: self.next({key: self.step, ...}, condition='var')
        if len(args) == 1 and isinstance(args[0], ast.Dict) and "condition" in keywords:
            cond_node = keywords.pop("condition")
            if not (
                isinstance(cond_node, ast.Constant) and isinstance(cond_node.value, str)
            ):
                self.parse_errors.append(
                    "Step *%s*: switch condition must be a string artifact name."
                    % self.name
                )
                self.invalid_tail_next = True
            else:
                self.condition = cond_node.value
            if keywords:
                self.parse_errors.append(
                    "Step *%s*: invalid keyword(s) for switch: %s"
                    % (self.name, ", ".join(sorted(keywords)))
                )
                self.invalid_tail_next = True
            cases, targets, ok = self._parse_switch_dict(args[0])
            self.switch_cases = cases
            self.out_funcs = [t for t in targets if t]
            if not cases:
                self.parse_errors.append(
                    "Step *%s* is a switch split but has no switch cases defined."
                    % self.name
                )
                self.invalid_tail_next = True
            elif not ok:
                self.invalid_tail_next = True
            if len(set(self.out_funcs)) < len(self.out_funcs) and ok:
                # duplicate target steps across different keys are allowed
                pass
            if ok:
                self.kind = "split-switch"
            return

        # Reject dict arguments without a condition keyword.
        if any(isinstance(arg, ast.Dict) for arg in args):
            self.parse_errors.append(
                "Step *%s*: a switch dictionary requires condition='var'."
                % self.name
            )
            self.invalid_tail_next = True
            return

        targets = []
        ok = True
        for arg in args:
            name = self._target_name(arg, "in self.next() arguments")
            if name is None:
                ok = False
            else:
                targets.append(name)
        self.out_funcs = targets

        if "condition" in keywords:
            self.parse_errors.append(
                "Step *%s*: condition= is only valid with a switch dictionary."
                % self.name
            )
            self.invalid_tail_next = True
            ok = False
            keywords.pop("condition", None)

        if "foreach" in keywords:
            foreach_node = keywords.pop("foreach")
            if not (
                isinstance(foreach_node, ast.Constant)
                and isinstance(foreach_node.value, str)
            ):
                self.parse_errors.append(
                    "Step *%s*: foreach must be a string artifact name." % self.name
                )
                self.invalid_tail_next = True
                ok = False
            else:
                self.foreach_param = foreach_node.value
            if keywords:
                self.parse_errors.append(
                    "Step *%s*: invalid keyword(s) for foreach: %s"
                    % (self.name, ", ".join(sorted(keywords)))
                )
                self.invalid_tail_next = True
                ok = False
            if len(self.out_funcs) != 1:
                self.parse_errors.append(
                    "Step *%s*: foreach transitions must specify exactly one "
                    "destination step." % self.name
                )
                self.invalid_tail_next = True
                ok = False
            if ok:
                self.kind = "foreach"
            return

        if keywords:
            self.parse_errors.append(
                "Step *%s*: invalid keyword(s) in self.next(): %s"
                % (self.name, ", ".join(sorted(keywords)))
            )
            self.invalid_tail_next = True
            ok = False

        if not targets:
            self.parse_errors.append(
                "Step *%s* specifies an invalid self.next() transition." % self.name
            )
            self.invalid_tail_next = True
            return

        if not ok:
            return

        if len(targets) == 1:
            if self.num_args == 2:
                self.kind = "join"
            elif self.num_args > 2:
                # reported by argument validation
                self.kind = "linear"
            else:
                self.kind = "linear"
        else:
            if len(set(targets)) != len(targets):
                self.parse_errors.append(
                    "Step *%s*: static branch targets must be distinct steps."
                    % self.name
                )
                self.invalid_tail_next = True
                return
            self.kind = "split"

    # -- display -----------------------------------------------------------

    def __repr__(self):
        return "<DAGNode %s kind=%s -> %s>" % (
            self.name,
            self.kind,
            ",".join(self.out_funcs),
        )


class FlowGraph:
    """Graph of a flow class with validation and show rendering."""

    def __init__(self, flow_cls):
        self.flow_cls = flow_cls
        self.flow_name = getattr(flow_cls, "__name__", str(flow_cls))
        self.doc = inspect.cleandoc(getattr(flow_cls, "__doc__", "") or "")
        self.nodes = {}
        for attr in dir(flow_cls):
            if attr.startswith("__"):
                continue
            try:
                value = getattr(flow_cls, attr)
            except Exception:
                continue
            if is_step_function(value):
                self.nodes[attr] = DAGNode(attr, value)
        self.start_step = None
        self.end_step = None
        self._identify_start_end()
        for node in self.nodes.values():
            if (
                node.is_end
                and node.kind is None
                and not node.has_tail_next
                and not node.invalid_tail_next
                and not node.parse_errors
            ):
                node.kind = "linear"
        self._build_edges()
        self._traverse_graph()
        self.sorted_nodes = self._topological_order()

    def __contains__(self, name):
        return name in self.nodes

    def __getitem__(self, name):
        return self.nodes[name]

    def __iter__(self):
        return iter(self.nodes.values())

    # -- start/end ---------------------------------------------------------

    def _identify_start_end(self):
        self._start_errors = []
        self._end_errors = []
        nodes = self.nodes

        annotated_starts = [n for n in nodes.values() if n.is_start_annotation]
        named_start = nodes.get("start")
        if len(annotated_starts) > 1:
            self._start_errors.append(
                "Multiple steps annotated with @step(start=True): %s. "
                "Exactly one is allowed."
                % ", ".join(sorted(n.name for n in annotated_starts))
            )
        elif annotated_starts:
            self.start_step = annotated_starts[0].name
            if named_start is not None and named_start.name != self.start_step:
                self._start_errors.append(
                    "Ambiguous start step: step '%s' is annotated with "
                    "@step(start=True) but a step named 'start' also exists. "
                    "Remove the 'start' name or the @step(start=True) annotation."
                    % self.start_step
                )
        elif named_start is not None:
            self.start_step = named_start.name
        else:
            self._start_errors.append(
                "Your flow must have exactly one start step. Either name a step "
                "'start' or use @step(start=True)."
            )

        annotated_ends = [n for n in nodes.values() if n.is_end_annotation]
        named_end = nodes.get("end")
        if len(annotated_ends) > 1:
            self._end_errors.append(
                "Multiple steps annotated with @step(end=True): %s. "
                "Exactly one is allowed."
                % ", ".join(sorted(n.name for n in annotated_ends))
            )
        elif annotated_ends:
            self.end_step = annotated_ends[0].name
            if named_end is not None and named_end.name != self.end_step:
                self._end_errors.append(
                    "Ambiguous end step: step '%s' is annotated with "
                    "@step(end=True) but a step named 'end' also exists. "
                    "Remove the 'end' name or the @step(end=True) annotation."
                    % self.end_step
                )
        elif named_end is not None:
            self.end_step = named_end.name
        else:
            self._end_errors.append(
                "Your flow must have exactly one end step. Either name a step "
                "'end' or use @step(end=True)."
            )

        if self.start_step in nodes:
            nodes[self.start_step].is_start = True
        if self.end_step in nodes:
            nodes[self.end_step].is_end = True

    def _build_edges(self):
        for node in self.nodes.values():
            node.in_funcs = set()
        for node in self.nodes.values():
            for target in node.out_funcs:
                if target in self.nodes:
                    self.nodes[target].in_funcs.add(node.name)

    # -- traversal and matching joins --------------------------------------

    def _traverse_graph(self):
        self._traverse_errors = []
        if self.start_step not in self.nodes:
            return
        visited = set()

        def walk(name, stack, branch_path):
            node = self.nodes.get(name)
            if node is None:
                return
            key = (name, tuple(s for s, _ in stack))
            node.split_parents = [s for s, _ in stack]
            for split_name, branch in branch_path.items():
                node.branch_of[split_name] = branch
            if key in visited:
                return
            visited.add(key)

            if node.kind in ("split", "foreach"):
                branches = list(node.out_funcs)
                new_stack = stack + [(name, branches)]
                for target in branches:
                    if target in self.nodes:
                        bp = dict(branch_path)
                        bp[name] = target
                        walk(target, new_stack, bp)
            elif node.kind == "join":
                if stack:
                    split_name, branches = stack[-1]
                    node.matching_split = split_name
                    split_node = self.nodes[split_name]
                    if split_node.matching_join is None:
                        split_node.matching_join = name
                    elif split_node.matching_join != name:
                        self._traverse_errors.append(
                            "Split at step *%s* is matched by multiple joins: "
                            "*%s* and *%s*."
                            % (split_name, split_node.matching_join, name)
                        )
                    for target in node.out_funcs:
                        if target in self.nodes:
                            walk(target, stack[:-1], branch_path)
                else:
                    node.matching_split = None
                    for target in node.out_funcs:
                        if target in self.nodes:
                            walk(target, stack, branch_path)
            else:
                for target in node.out_funcs:
                    if target in self.nodes:
                        walk(target, stack, branch_path)

        walk(self.start_step, [], {})

    # -- topological order -------------------------------------------------

    def _topological_order(self):
        indegree = {name: 0 for name in self.nodes}
        for node in self.nodes.values():
            for target in node.out_funcs:
                if target in self.nodes and target != node.name:
                    indegree[target] += 1
        queue = sorted(name for name, deg in indegree.items() if deg == 0)
        order = []
        while queue:
            name = queue.pop(0)
            order.append(name)
            for target in self.nodes[name].out_funcs:
                if target in self.nodes:
                    indegree[target] -= 1
                    if indegree[target] == 0:
                        queue.append(target)
                        queue.sort()
        for name in sorted(self.nodes):
            if name not in order:
                order.append(name)
        return order

    # -- validation --------------------------------------------------------

    def validate(self):
        """Return a list of human-readable validation errors (empty if valid)."""
        errors = []
        nodes = self.nodes
        if not nodes:
            return ["Flow *%s* has no @step methods." % self.flow_name]

        errors.extend(self._start_errors)
        errors.extend(self._end_errors)
        errors.extend(self._traverse_errors)

        for node in nodes.values():
            errors.extend(node.parse_errors)

            # naming rules
            if node.name in _RESERVED_STEP_NAMES:
                errors.append(
                    "Step name *%s* is a reserved word. Choose another name "
                    "for the step." % node.name
                )
            elif not _STEP_NAME_RE.match(node.name):
                errors.append(
                    "Step *%s* has an invalid name. Only lowercase ascii "
                    "letters, digits and underscores are allowed, and the name "
                    "may not start with an underscore or digit." % node.name
                )

            # signature rules
            if node.signature_error:
                errors.append(node.signature_error)
            elif node.num_args > 2:
                errors.append(
                    "Step *%s* has too many arguments. Normal steps take only "
                    "'self'. Join steps take 'self' and 'inputs'." % node.name
                )
            elif node.num_args == 2 and node.kind not in ("join", None):
                errors.append(
                    "Step *%s* takes an extra input argument but is not a "
                    "linear join step (join steps cannot split, foreach, or "
                    "switch in the same step)." % node.name
                )
            elif node.kind == "join" and node.num_args != 2:
                errors.append(
                    "Step *%s* is missing the 'inputs' argument required for "
                    "join steps." % node.name
                )

            # decorator restrictions
            if node.catch_spec is not None and node.kind == "foreach":
                errors.append(
                    "@catch is defined for step *%s* but @catch is not "
                    "supported on foreach split steps." % node.name
                )
            if node.catch_spec is not None and node.kind == "split-switch":
                errors.append(
                    "@catch is defined for step *%s* but @catch is not "
                    "supported on conditional switch steps." % node.name
                )

            # transition presence/completeness (start/end aware)
            if node.is_end:
                if node.has_tail_next or node.invalid_tail_next:
                    errors.append(
                        "The terminal step *%s* should not have a self.next() "
                        "transition. Just remove it." % node.name
                    )
                if node.num_args > 1:
                    errors.append(
                        "The terminal step *%s* should not be a join step (it "
                        "gets an extra argument). Add a join step before it."
                        % node.name
                    )
            else:
                if node.kind is None and not node.invalid_tail_next:
                    if not node.has_tail_next:
                        errors.append(
                            "Step *%s* is missing a self.next() transition to "
                            "the next step." % node.name
                        )
                elif node.invalid_tail_next:
                    errors.append(
                        "Step *%s* specifies an invalid self.next() transition. "
                        "Valid forms: Linear self.next(self.step), Branch "
                        "self.next(self.a, self.b), Foreach "
                        "self.next(self.step, foreach='var'), Switch "
                        "self.next({key: self.step}, condition='var')." % node.name
                    )

            # unknown transition targets
            for target in node.out_funcs:
                if target not in nodes:
                    errors.append(
                        "Step *%s* specifies a self.next() transition to an "
                        "unknown step *%s*." % (node.name, target)
                    )

            # switch-specific checks
            if node.kind == "split-switch":
                if len(node.out_funcs) < 2:
                    errors.append(
                        "Step *%s* is a switch split but defines %d "
                        "transition(s). Switch splits must define at least 2 "
                        "transitions." % (node.name, len(node.out_funcs))
                    )
                if not node.condition:
                    errors.append(
                        "Step *%s* is a switch split but has no condition "
                        "variable." % node.name
                    )
                if not node.switch_cases:
                    errors.append(
                        "Step *%s* is a switch split but has no switch cases "
                        "defined." % node.name
                    )

            # end/start degree
            if node.is_start and node.in_funcs:
                errors.append(
                    "The start step *%s* has incoming transitions from %s. "
                    "A start step must have no incoming transitions."
                    % (node.name, ", ".join(sorted(node.in_funcs)))
                )
            if node.is_end and node.out_funcs:
                errors.append(
                    "The end step *%s* has outgoing transitions. An end step "
                    "must have no outgoing transitions (no self.next())."
                    % node.name
                )

        # acyclicity (including self-loops)
        cycle = self._find_cycle()
        if cycle:
            errors.append("Flow graph has a cycle: %s." % "->".join(cycle))

        # reachability from start
        if self.start_step in nodes:
            reachable = self._reachable_from(self.start_step)
            for name in sorted(nodes):
                if name not in reachable:
                    errors.append(
                        "Step *%s* is unreachable from the entry step *%s*. "
                        "Add self.next(%s) in another step or remove *%s*."
                        % (name, self.start_step, name, name)
                    )
        if self.end_step in nodes:
            can_reach_end = self._can_reach(self.end_step)
            for name in sorted(nodes):
                if name not in can_reach_end and name != self.end_step:
                    errors.append(
                        "Step *%s* cannot reach the end step *%s*."
                        % (name, self.end_step)
                    )

        # split / join balance and matching
        for node in nodes.values():
            if node.kind in ("split", "foreach") and node.matching_join is None:
                errors.append(
                    "The split at step *%s* was not joined. Add a join step "
                    "before the end step." % node.name
                )
            if node.kind == "join":
                if node.matching_split is None:
                    errors.append(
                        "Step *%s* seems like a join step (it takes an extra "
                        "input argument) but it is not preceded by a split. "
                        "Ensure that there is a matching split for every join."
                        % node.name
                    )
                else:
                    split = nodes[node.matching_split]
                    expected = set(split.out_funcs)
                    resolved = set()
                    cross = False
                    for parent in node.in_funcs:
                        pnode = nodes.get(parent)
                        if pnode is None:
                            continue
                        if node.matching_split in pnode.branch_of:
                            resolved.add(pnode.branch_of[node.matching_split])
                        else:
                            cross = True
                    if cross or not resolved <= expected:
                        errors.append(
                            "Step *%s* joins steps from unrelated splits. "
                            "Ensure that there is a matching join for every "
                            "split." % node.name
                        )
                    elif resolved != expected:
                        errors.append(
                            "Step *%s* seems like a join step but an incorrect "
                            "number of paths (%s) lead to it. This join was "
                            "expecting %d incoming path(s) from split step *%s* "
                            "(%s)."
                            % (
                                node.name,
                                ", ".join(sorted(resolved)) or "none",
                                len(expected),
                                split.name,
                                ", ".join(split.out_funcs),
                            )
                        )
                # conditional path directly into a join
                switch_parents = sorted(
                    p
                    for p in node.in_funcs
                    if nodes.get(p) is not None and nodes[p].kind == "split-switch"
                )
                if switch_parents:
                    errors.append(
                        "A conditional path cannot lead directly to a join "
                        "step. In the conditional step(s) %s one or more paths "
                        "transition directly to join step *%s*. Add an "
                        "intermediate unconditional step on that path."
                        % (", ".join(switch_parents), node.name)
                    )

            if node.kind == "foreach":
                bad = [
                    t
                    for t in node.out_funcs
                    if nodes.get(t) is not None and nodes[t].kind == "join"
                ]
                if bad:
                    errors.append(
                        "Step *%s* is a foreach split that has no children: it "
                        "is followed immediately by a join step, *%s*. Add at "
                        "least one step between the split and the join."
                        % (node.name, bad[0])
                    )

        return errors

    def assert_valid(self):
        errors = self.validate()
        if errors:
            raise FlowValidationError(
                "Flow *%s* is invalid:\n%s"
                % (self.flow_name, "\n".join("  - " + e for e in errors))
            )

    def _reachable_from(self, start_name):
        seen = set()
        stack = [start_name]
        while stack:
            name = stack.pop()
            if name in seen or name not in self.nodes:
                continue
            seen.add(name)
            stack.extend(self.nodes[name].out_funcs)
        return seen

    def _can_reach(self, target_name):
        reverse = {name: set() for name in self.nodes}
        for node in self.nodes.values():
            for target in node.out_funcs:
                if target in self.nodes:
                    reverse[target].add(node.name)
        seen = set()
        stack = [target_name]
        while stack:
            name = stack.pop()
            if name in seen or name not in self.nodes:
                continue
            seen.add(name)
            stack.extend(reverse[name])
        return seen

    def _find_cycle(self):
        WHITE, GRAY, BLACK = 0, 1, 2
        color = {name: WHITE for name in self.nodes}
        path = []

        def dfs(name):
            color[name] = GRAY
            path.append(name)
            for target in self.nodes[name].out_funcs:
                if target not in self.nodes:
                    continue
                if color[target] == GRAY:
                    idx = path.index(target)
                    return path[idx:] + [target]
                if color[target] == WHITE:
                    found = dfs(target)
                    if found:
                        return found
            path.pop()
            color[name] = BLACK
            return None

        for name in sorted(self.nodes):
            if color[name] == WHITE:
                found = dfs(name)
                if found:
                    return found
        return None

    # -- rendering ---------------------------------------------------------

    def show_text(self):
        """Render a readable description of the flow structure."""
        lines = ["Flow *%s*" % self.flow_name]
        if self.doc:
            lines.append("")
            lines.append(self.doc)
        for name in self.sorted_nodes:
            node = self.nodes[name]
            lines.append("")
            if node.retry_spec:
                lines.append("@retry(times=%d)" % node.retry_spec["times"])
            if node.catch_spec:
                var = node.catch_spec.get("var")
                lines.append("@catch(%s)" % ("var=%r" % var if var else ""))
            role = ""
            if node.is_start:
                role = " [start]"
            if node.is_end:
                role = " [end]"
            kind = node.kind or "invalid"
            lines.append("Step *%s* (%s)%s" % (name, kind, role))
            lines.append("  " + (node.doc.replace("\n", "\n  ") if node.doc else "?"))
            if node.kind == "foreach":
                lines.append(
                    "  => %s (foreach=%r)"
                    % (", ".join(node.out_funcs), node.foreach_param)
                )
            elif node.kind == "split-switch":
                case_text = ", ".join(
                    "%r: %s" % (k, v) for k, v in node.switch_cases.items()
                )
                lines.append(
                    "  => switch on %r {%s}" % (node.condition, case_text)
                )
            elif node.out_funcs:
                lines.append("  => %s" % ", ".join(node.out_funcs))
        return "\n".join(lines) + "\n"
