import pytest

from mini_metaflow.current import current, running_context
from mini_metaflow.decorators import (
    catch,
    get_catch_spec,
    get_retry_spec,
    is_step_function,
    retry,
    step,
)
from mini_metaflow.exceptions import MetaflowException


def test_step_decorator_marks_functions():
    @step
    def start(self):
        pass

    @step(start=True)
    def entry(self):
        pass

    @step(end=True)
    def finish(self):
        pass

    @step(start=True, end=True)
    def only(self):
        pass

    assert is_step_function(start) and start._mini_start is False and start._mini_end is False
    assert entry._mini_start is True and entry._mini_end is False
    assert finish._mini_end is True and finish._mini_start is False
    assert only._mini_start is True and only._mini_end is True
    assert not is_step_function(lambda self: None)
    with pytest.raises(TypeError):
        step(123)


def test_decorator_stacking_preserves_metadata_either_order():
    @step
    @retry(times=2, minutes_between_retries=0)
    @catch(var="err", print_exception=False)
    def a(self):
        pass

    @retry(times=1)
    @catch(var="boom")
    @step
    def b(self):
        pass

    for fn in (a, b):
        assert is_step_function(fn)
        assert get_retry_spec(fn) is not None
        assert get_catch_spec(fn) is not None

    assert get_retry_spec(a) == {"times": 2, "minutes_between_retries": 0}
    assert get_catch_spec(a) == {"var": "err", "print_exception": False}
    assert get_catch_spec(b) == {"var": "boom", "print_exception": True}


def test_retry_validation():
    assert get_retry_spec(retry()(lambda self: None)) == {
        "times": 3,
        "minutes_between_retries": 2,
    }
    for bad in (-1, 1.5, True, "3"):
        with pytest.raises(MetaflowException):
            retry(times=bad)
    for bad in (-1, True, "2"):
        with pytest.raises(MetaflowException):
            retry(times=1, minutes_between_retries=bad)
    with pytest.raises(TypeError):
        retry(times=1)(42)


def test_catch_validation():
    assert get_catch_spec(catch()(lambda self: None)) == {
        "var": None,
        "print_exception": True,
    }
    for bad in ("1abc", "has space", "class", "_private", 5):
        with pytest.raises(MetaflowException):
            catch(var=bad)
    with pytest.raises(MetaflowException):
        catch(print_exception="yes")
    with pytest.raises(TypeError):
        catch()(42)


def test_current_context_outside_and_inside_flow():
    assert current.is_running_flow is False
    assert current.pathspec is None
    assert current.flow_name is None
    assert current.retry_count == 0

    fields = dict(
        flow_name="DemoFlow",
        run_id="3",
        step_name="train",
        task_id="00007",
        retry_count=1,
        origin_run_id="2",
        namespace="",
        username="tester",
        tempdir="/tmp/x",
    )
    with running_context(**fields):
        assert current.is_running_flow is True
        assert current.flow_name == "DemoFlow"
        assert current.run_id == "3"
        assert current.step_name == "train"
        assert current.task_id == "00007"
        assert current.pathspec == "DemoFlow/3/train/00007"
        assert current.retry_count == 1
        assert current.origin_run_id == "2"
        assert current.namespace == ""
        assert current.username == "tester"
        assert current.tempdir == "/tmp/x"

    assert current.is_running_flow is False
    assert current.pathspec is None
