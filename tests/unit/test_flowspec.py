import pytest

from mini_metaflow import FlowSpec, InvalidNextException, MetaflowException, Parameter, step
from mini_metaflow.exceptions import (
    MissingInMergeArtifactsException,
    ParameterError,
    UnhandledInMergeArtifactsException,
)
from mini_metaflow.flowspec import Branch, Inputs


class DemoFlow(FlowSpec):
    alpha = Parameter("alpha", default=0.5)

    @step
    def start(self):
        self.next(self.a_step)

    @step
    def a_step(self):
        self.next(self.end)

    @step
    def b_step(self):
        self.next(self.end)

    @step
    def end(self):
        pass


def make(step_name="start", is_join=False, parameters=None, artifacts=None,
         foreach_stack=None, valid_steps=("start", "a_step", "b_step", "end")):
    return DemoFlow._task_instance(
        parameters=parameters if parameters is not None else {"alpha": 0.5},
        artifacts=artifacts or {},
        foreach_stack=foreach_stack or [],
        step_name=step_name,
        is_join=is_join,
        valid_steps=list(valid_steps),
    )


def test_parameters_are_readonly_descriptors():
    assert isinstance(DemoFlow.alpha, Parameter)
    obj = make(parameters={"alpha": 2.5})
    assert obj.alpha == 2.5
    with pytest.raises(AttributeError, match="read-only"):
        obj.alpha = 7
    assert obj.alpha == 2.5
    # outside a task context, the parameter raises a clear error
    bare = DemoFlow.__new__(DemoFlow)
    with pytest.raises(AttributeError, match="only available inside a running task"):
        bare.alpha


def test_parameter_definition_conflicts():
    class HasParam(FlowSpec):
        widget = Parameter("widget", default=1)

    with pytest.raises(ParameterError, match="conflicts with a @step method"):

        class BadStepParam(HasParam):
            @step
            def widget(self):
                pass

    with pytest.raises(ParameterError, match="conflicts with a FlowSpec attribute"):

        class BadReservedParam(FlowSpec):
            input = Parameter("inp", default=1)

            @step
            def start(self):
                pass

    with pytest.raises(ParameterError, match="conflicts with a FlowSpec attribute"):

        class BadNameParam(FlowSpec):
            name = Parameter("name", default="x")

            @step
            def start(self):
                pass

    with pytest.raises(ParameterError, match="underscore"):

        class BadPrivateParam(FlowSpec):
            _hidden = Parameter("hidden", default=1)

            @step
            def start(self):
                pass


def test_artifact_capture_and_foreach_properties():
    obj = make(artifacts={"x": 1}, foreach_stack=[(1, 3, "b")])
    assert obj.input == "b"
    assert obj.index == 1
    assert obj.foreach_stack() == [(1, 3, "b")]
    obj.y = 2
    obj._private = 3
    captured = obj._capture_artifacts()
    assert captured == {"alpha": 0.5, "name": "DemoFlow", "x": 1, "y": 2}
    assert obj._private == 3  # private attributes remain accessible but not artifacts

    fresh = make()
    assert fresh.input is None and fresh.index is None
    assert fresh.foreach_stack() == []


def test_next_linear_split_foreach_and_switch():
    obj = make()
    obj.next(obj.end)
    assert obj._mini_transition == {"kind": "linear", "targets": ["end"]}
    with pytest.raises(InvalidNextException, match="more than once"):
        obj.next(obj.end)

    obj = make()
    obj.next(obj.a_step, obj.b_step)
    assert obj._mini_transition["kind"] == "split"
    assert obj._mini_transition["targets"] == ["a_step", "b_step"]

    obj = make()
    with pytest.raises(InvalidNextException, match="distinct steps"):
        obj.next(obj.a_step, obj.a_step)

    obj = make()
    with pytest.raises(InvalidNextException, match="Foreach artifact"):
        obj.next(obj.end, foreach="items")
    obj.items = [1, 2]
    obj.next(obj.end, foreach="items")
    assert obj._mini_transition == {
        "kind": "foreach",
        "targets": ["end"],
        "foreach": "items",
    }

    obj = make()
    obj.items = [1, 2]
    with pytest.raises(InvalidNextException, match="exactly one destination"):
        obj.next(obj.a_step, obj.b_step, foreach="items")

    obj = make()
    with pytest.raises(InvalidNextException, match="condition"):
        obj.next({"x": obj.end})
    with pytest.raises(InvalidNextException, match="at least two cases"):
        obj.next({"x": obj.end}, condition="alpha")
    obj.choice = "x"
    obj.next({"x": obj.end, "y": obj.a_step}, condition="choice")
    assert obj._mini_transition == {
        "kind": "switch",
        "targets": ["end"],
        "condition": "choice",
    }
    obj2 = make()
    obj2.choice = "missing"
    with pytest.raises(RuntimeError, match="does not match any case key"):
        obj2.next({"x": obj2.end, "y": obj2.a_step}, condition="choice")


def test_next_validation_errors():
    obj = make()
    with pytest.raises(InvalidNextException):
        obj.next()
    with pytest.raises(InvalidNextException, match="not a @step method"):
        obj.next(42)
    with pytest.raises(InvalidNextException, match="not a @step method"):
        obj.next(obj._capture_artifacts)
    with pytest.raises(InvalidNextException, match="Unknown keyword"):
        obj.next(obj.end, bogus=1)
    with pytest.raises(InvalidNextException):
        obj.next([1, 2])

    other = make()
    with pytest.raises(InvalidNextException, match="different flow instance"):
        obj.next(other.end)

    # target must be a known step in the valid_steps set
    restricted = make(valid_steps=["start"])
    with pytest.raises(InvalidNextException, match="not a known step"):
        restricted.next(restricted.end)


def test_branch_and_inputs_proxy():
    b1 = Branch("a", {"x": 1, "common": 5}, {"x": "sx1", "common": "sc"})
    b2 = Branch("b", {"x": 2, "common": 5}, {"x": "sx2", "common": "sc"})
    inputs = Inputs([b1, b2])
    assert len(inputs) == 2
    assert list(inputs) == [b1, b2]
    assert inputs.a.x == 1
    assert inputs.b.x == 2
    assert inputs[0] is b1
    assert inputs["b"].common == 5
    assert inputs.a["x"] == 1
    assert inputs.a.step_name == "a"
    with pytest.raises(AttributeError):
        inputs.missing
    with pytest.raises(AttributeError):
        inputs.a.missing
    with pytest.raises(AttributeError):
        b1.missing

    dup = Inputs([Branch("p", {"v": 1}, {"v": "s1"}), Branch("p", {"v": 2}, {"v": "s2"})])
    assert [b.v for b in dup] == [1, 2]
    with pytest.raises(AttributeError, match="Multiple inputs"):
        dup.p


def test_merge_artifacts_propagates_and_skips():
    b1 = Branch("a", {"shared": "v", "only_a": 1, "common": 5}, {"shared": "s", "only_a": "a1", "common": "c"})
    b2 = Branch("b", {"shared": "v", "only_b": 2, "common": 5}, {"shared": "s", "only_b": "b2", "common": "c"})
    inputs = Inputs([b1, b2])
    obj = make(step_name="join", is_join=True, parameters={"alpha": 0.5})
    obj.merge_artifacts(inputs)
    assert obj.shared == "v"
    assert obj.only_a == 1 and obj.only_b == 2
    assert obj.common == 5
    assert obj.alpha == 0.5


def test_merge_artifacts_conflict_and_overrides():
    b1 = Branch("a", {"x": 1, "keep": "k"}, {"x": "x1", "keep": "k"})
    b2 = Branch("b", {"x": 2, "keep": "k"}, {"x": "x2", "keep": "k"})
    inputs = Inputs([b1, b2])

    obj = make(step_name="join", is_join=True)
    with pytest.raises(UnhandledInMergeArtifactsException) as exc:
        obj.merge_artifacts(inputs)
    assert exc.value.conflict_names == ["x"]
    assert "x" in str(exc.value)

    # explicitly set values are skipped
    obj = make(step_name="join", is_join=True)
    obj.x = 99
    obj.merge_artifacts(inputs)
    assert obj.x == 99 and obj.keep == "k"

    # conflicting identical values with identical content shas merge fine
    same = Inputs([
        Branch("a", {"v": [1, 2]}, {"v": "same"}),
        Branch("b", {"v": [1, 2]}, {"v": "same"}),
    ])
    obj = make(step_name="join", is_join=True)
    obj.merge_artifacts(same)
    assert obj.v == [1, 2]

    # identical shas are not enough if values differ? sha drives conflict detection
    different_sha = Inputs([
        Branch("a", {"v": 1}, {"v": "sha1"}),
        Branch("b", {"v": 1}, {"v": "sha2"}),
    ])
    obj = make(step_name="join", is_join=True)
    with pytest.raises(UnhandledInMergeArtifactsException):
        obj.merge_artifacts(different_sha)


def test_merge_artifacts_include_exclude_and_errors():
    b1 = Branch("a", {"x": 1, "y": 3, "common": 5}, {"x": "x1", "y": "y1", "common": "c"})
    b2 = Branch("b", {"x": 2, "y": 4, "common": 5}, {"x": "x2", "y": "y2", "common": "c"})
    inputs = Inputs([b1, b2])

    obj = make(step_name="join", is_join=True)
    obj.x = 10
    obj.merge_artifacts(inputs, exclude=["y"])
    assert obj.x == 10 and obj.common == 5 and not hasattr(obj, "y")

    obj = make(step_name="join", is_join=True)
    obj.merge_artifacts(inputs, include=["common"])
    assert obj.common == 5
    assert not hasattr(obj, "x") and not hasattr(obj, "y")

    obj = make(step_name="join", is_join=True)
    with pytest.raises(MissingInMergeArtifactsException) as exc:
        obj.merge_artifacts(inputs, include=["common", "nope"])
    assert exc.value.missing_names == ["nope"]

    obj = make(step_name="join", is_join=True)
    with pytest.raises(MetaflowException, match="both include and exclude"):
        obj.merge_artifacts(inputs, include=["common"], exclude=["x"])

    non_join = make(step_name="a_step", is_join=False)
    with pytest.raises(MetaflowException, match="only be called in a join step"):
        non_join.merge_artifacts(inputs)

    obj = make(step_name="join", is_join=True)
    with pytest.raises(MetaflowException, match="expects the inputs"):
        obj.merge_artifacts(["not", "inputs"])

    # parameters are never overwritten by incoming branch artifacts
    param_inputs = Inputs([
        Branch("a", {"alpha": 99}, {"alpha": "sa"}),
        Branch("b", {"alpha": 99}, {"alpha": "sb"}),
    ])
    obj = make(step_name="join", is_join=True, parameters={"alpha": 0.5})
    obj.merge_artifacts(param_inputs)
    assert obj.alpha == 0.5
