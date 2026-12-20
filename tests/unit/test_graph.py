import pytest

from mini_metaflow.decorators import catch, retry, step
from mini_metaflow.exceptions import FlowValidationError
from mini_metaflow.graph import FlowGraph


def valid(cls):
    graph = FlowGraph(cls)
    errors = graph.validate()
    assert errors == [], "unexpected validation errors: %r" % (errors,)
    return graph


def invalid(cls, *needles):
    graph = FlowGraph(cls)
    errors = graph.validate()
    assert errors, "expected validation errors for %s" % cls.__name__
    joined = "\n".join(errors)
    for needle in needles:
        assert needle.lower() in joined.lower(), "%r not found in:\n%s" % (
            needle,
            joined,
        )
    with pytest.raises(FlowValidationError):
        graph.assert_valid()
    return errors


def test_linear_flow_is_valid_and_renders():
    class LinearFlow:
        """A tiny linear flow."""

        @step
        def start(self):
            """Start here."""
            self.next(self.a)

        @step
        def a(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    graph = valid(LinearFlow)
    assert graph.flow_name == "LinearFlow"
    assert graph.start_step == "start" and graph.end_step == "end"
    assert graph["start"].kind == "linear"
    assert graph["start"].out_funcs == ["a"]
    assert graph["a"].in_funcs == {"start"}
    assert graph["end"].is_end and not graph["end"].is_start
    assert graph.sorted_nodes == ["start", "a", "end"]
    text = graph.show_text()
    assert "Flow *LinearFlow*" in text
    assert "Step *start* (linear) [start]" in text
    assert "=> a" in text
    assert "Start here." in text


def test_annotated_start_and_end_are_recognized():
    class AnnotatedFlow:
        @step(start=True)
        def begin(self):
            self.next(self.finish)

        @step(end=True)
        def finish(self):
            pass

    graph = valid(AnnotatedFlow)
    assert graph.start_step == "begin" and graph.end_step == "finish"
    assert graph["begin"].is_start and graph["finish"].is_end


def test_single_annotated_start_end_step_is_valid():
    class SingleStepFlow:
        @step(start=True, end=True)
        def only(self):
            pass

    graph = valid(SingleStepFlow)
    assert graph.start_step == "only" and graph.end_step == "only"


def test_static_branch_and_join_are_matched():
    class BranchFlow:
        @step
        def start(self):
            self.next(self.a, self.b)

        @step
        def a(self):
            self.next(self.join)

        @step
        def b(self):
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    graph = valid(BranchFlow)
    assert graph["start"].kind == "split"
    assert graph["join"].kind == "join"
    assert graph["start"].matching_join == "join"
    assert graph["join"].matching_split == "start"
    assert graph["join"].in_funcs == {"a", "b"}
    assert graph["join"].out_funcs == ["end"]


def test_foreach_and_nested_foreach_are_matched():
    class NestedForeachFlow:
        @step
        def start(self):
            self.next(self.outer, foreach="outer_items")

        @step
        def outer(self):
            self.next(self.inner, foreach="inner_items")

        @step
        def inner(self):
            self.next(self.inner_join)

        @step
        def inner_join(self, inputs):
            self.next(self.outer_join)

        @step
        def outer_join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    graph = valid(NestedForeachFlow)
    assert graph["start"].kind == "foreach"
    assert graph["start"].foreach_param == "outer_items"
    assert graph["outer"].kind == "foreach"
    assert graph["outer"].foreach_param == "inner_items"
    assert graph["start"].matching_join == "outer_join"
    assert graph["outer"].matching_join == "inner_join"
    assert graph["inner_join"].matching_split == "outer"
    assert graph["outer_join"].matching_split == "start"


def test_branch_inside_foreach_is_matched():
    class BranchInForeachFlow:
        @step
        def start(self):
            self.next(self.split_step, foreach="items")

        @step
        def split_step(self):
            self.next(self.a, self.b)

        @step
        def a(self):
            self.next(self.inner_join)

        @step
        def b(self):
            self.next(self.inner_join)

        @step
        def inner_join(self, inputs):
            self.next(self.outer_join)

        @step
        def outer_join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    graph = valid(BranchInForeachFlow)
    assert graph["split_step"].matching_join == "inner_join"
    assert graph["start"].matching_join == "outer_join"
    assert graph["inner_join"].in_funcs == {"a", "b"}


def test_switch_flow_needs_no_join():
    class CoinFlipFlow:
        @step
        def start(self):
            self.next({"head": self.head, "tails": self.tails}, condition="choice")

        @step
        def head(self):
            self.next(self.end)

        @step
        def tails(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    graph = valid(CoinFlipFlow)
    node = graph["start"]
    assert node.kind == "split-switch"
    assert node.condition == "choice"
    assert node.switch_cases == {"head": "head", "tails": "tails"}
    assert node.out_funcs == ["head", "tails"]
    assert graph["end"].kind == "linear"
    assert "switch on 'choice'" in graph.show_text()


def test_decorator_metadata_and_catch_validation_on_special_steps():
    class DecoratedFlow:
        @step
        @retry(times=2, minutes_between_retries=0)
        def start(self):
            self.next(self.a)

        @step
        @catch(var="err", print_exception=False)
        def a(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    graph = valid(DecoratedFlow)
    assert graph["start"].retry_spec == {"times": 2, "minutes_between_retries": 0}
    assert graph["a"].catch_spec == {"var": "err", "print_exception": False}
    assert graph["end"].retry_spec is None and graph["end"].catch_spec is None

    class CatchForeachFlow:
        @step
        @catch(var="err")
        def start(self):
            self.next(self.a, foreach="items")

        @step
        def a(self):
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(CatchForeachFlow, "@catch", "foreach")

    class CatchSwitchFlow:
        @step
        @catch(var="err")
        def start(self):
            self.next({"x": self.a, "y": self.b}, condition="c")

        @step
        def a(self):
            self.next(self.end)

        @step
        def b(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(CatchSwitchFlow, "@catch", "conditional")


def test_missing_start_or_end():
    class NoStart:
        @step
        def a(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(NoStart, "start step")

    class NoEnd:
        @step
        def start(self):
            self.next(self.a)

        @step
        def a(self):
            pass

    invalid(NoEnd, "end step")


def test_start_end_annotation_conflicts_and_duplicates():
    class ConflictStart:
        @step
        def start(self):
            self.next(self.end)

        @step(start=True)
        def begin(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(ConflictStart, "Ambiguous start")

    class TwoAnnotatedStarts:
        @step(start=True)
        def one(self):
            self.next(self.end)

        @step(start=True)
        def two(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(TwoAnnotatedStarts, "Multiple steps annotated")

    class EndHasNext:
        @step
        def start(self):
            self.next(self.end)

        @step
        def end(self):
            self.next(self.end)

    invalid(EndHasNext, "terminal step", "outgoing")

    class EndIsJoin:
        @step
        def start(self):
            self.next(self.a, self.b)

        @step
        def a(self):
            self.next(self.end)

        @step
        def b(self):
            self.next(self.end)

        @step
        def end(self, inputs):
            pass

    invalid(EndIsJoin, "join step")


def test_missing_next_and_invalid_transitions():
    class MissingNext:
        @step
        def start(self):
            self.next(self.a)

        @step
        def a(self):
            pass

        @step
        def end(self):
            pass

    invalid(MissingNext, "missing a self.next()")

    class UnknownTarget:
        @step
        def start(self):
            self.next(self.nope)

        @step
        def end(self):
            pass

    invalid(UnknownTarget, "unknown step")

    class BadArg:
        @step
        def start(self):
            self.next("a")

        @step
        def a(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(BadArg, "invalid self.next()")

    class DuplicateBranch:
        @step
        def start(self):
            self.next(self.a, self.a)

        @step
        def a(self):
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(DuplicateBranch, "distinct")

    class BadKeyword:
        @step
        def start(self):
            self.next(self.a, foreach="items", bogus=True)

        @step
        def a(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(BadKeyword, "invalid keyword")

    class BadForeach:
        @step
        def start(self):
            self.next(self.a, self.b, foreach="items")

        @step
        def a(self):
            self.next(self.join)

        @step
        def b(self):
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(BadForeach, "foreach transitions must specify exactly one")

    class NonStringForeach:
        @step
        def start(self):
            self.next(self.a, foreach=123)

        @step
        def a(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(NonStringForeach, "foreach must be a string")


def test_step_names_and_arguments():
    class ReservedName:
        @step
        def start(self):
            self.next(self.input)

        @step
        def input(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(ReservedName, "reserved word")

    class BadCaseName:
        @step
        def start(self):
            self.next(self.Bad)

        @step
        def Bad(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(BadCaseName, "invalid name")

    class TooManyArgs:
        @step
        def start(self):
            self.next(self.a)

        @step
        def a(self, x, y):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(TooManyArgs, "too many arguments")

    class SplitWithInputs:
        @step
        def start(self):
            self.next(self.a)

        @step
        def a(self, inputs):
            self.next(self.b, self.c)

        @step
        def b(self):
            self.next(self.end)

        @step
        def c(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(SplitWithInputs, "extra input argument")


def test_cycles_orphans_and_dead_ends():
    class Cycle:
        @step
        def start(self):
            self.next(self.a)

        @step
        def a(self):
            self.next(self.b)

        @step
        def b(self):
            self.next(self.a)

        @step
        def end(self):
            pass

    invalid(Cycle, "cycle")

    class Orphan:
        @step
        def start(self):
            self.next(self.end)

        @step
        def unused(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(Orphan, "unreachable")


def test_split_join_balance_errors():
    class Unjoined:
        @step
        def start(self):
            self.next(self.a, self.b)

        @step
        def a(self):
            self.next(self.end)

        @step
        def b(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(Unjoined, "was not joined")

    class JoinWithoutSplit:
        @step
        def start(self):
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(JoinWithoutSplit, "not preceded by a split")

    class EmptyForeach:
        @step
        def start(self):
            self.next(self.join, foreach="items")

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(EmptyForeach, "no children")

    class MissingBranchAtJoin:
        @step
        def start(self):
            self.next(self.a, self.b)

        @step
        def a(self):
            self.next(self.join)

        @step
        def b(self):
            self.next(self.join)

        @step
        def c(self):
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(MissingBranchAtJoin, "unreachable", "unrelated splits")


def test_switch_errors_and_ambiguous_join():
    class SwitchOneCase:
        @step
        def start(self):
            self.next({"only": self.end}, condition="choice")

        @step
        def end(self):
            pass

    invalid(SwitchOneCase, "at least 2 transitions")

    class SwitchNoCondition:
        @step
        def start(self):
            self.next({"a": self.a, "b": self.b})

        @step
        def a(self):
            self.next(self.end)

        @step
        def b(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(SwitchNoCondition, "requires condition")

    class SwitchBadKey:
        @step
        def start(self):
            self.next({"a": self.a, "b": self.b}, condition="choice")

        @step
        def a(self):
            self.next(self.end)

        @step
        def b(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    # same target set, but declared inline expression key is invalid
    class BadKey2:
        @step
        def start(self):
            self.next({some_key: self.a, "b": self.b}, condition="choice")

        @step
        def a(self):
            self.next(self.end)

        @step
        def b(self):
            self.next(self.end)

        @step
        def end(self):
            pass

    valid(SwitchBadKey)
    invalid(BadKey2, "literal values")

    class AmbiguousJoin:
        @step
        def start(self):
            self.next(self.a, self.sw)

        @step
        def sw(self):
            self.next({"x": self.join, "y": self.join}, condition="c")

        @step
        def a(self):
            self.next(self.join)

        @step
        def join(self, inputs):
            self.next(self.end)

        @step
        def end(self):
            pass

    invalid(AmbiguousJoin, "conditional path cannot lead directly to a join")
