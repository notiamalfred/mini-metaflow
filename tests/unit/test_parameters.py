import pytest

from mini_metaflow.exceptions import ParameterError
from mini_metaflow.parameters import (
    JSONType,
    RESERVED_PARAMETER_NAMES,
    Parameter,
    parse_bool,
    parse_parameter_values,
)


def test_infer_scalar_types_from_defaults():
    assert Parameter("s", default="x").type is str
    assert Parameter("i", default=3).type is int
    assert Parameter("f", default=0.5).type is float
    assert Parameter("b", default=False).type is bool
    assert Parameter("none").type is str
    assert Parameter("explicit", type=float, default=1).type is float


def test_resolve_defaults_required_and_provided():
    p = Parameter("alpha", default=0.01)
    assert p.resolve(provided=False) == 0.01
    assert p.resolve("0.6", provided=True) == 0.6

    req = Parameter("n", required=True, type=int)
    with pytest.raises(ParameterError, match="required"):
        req.resolve(provided=False)
    assert req.resolve("7", provided=True) == 7

    opt = Parameter("maybe", type=str)
    assert opt.resolve(provided=False) is None

    # required is ignored when a default exists
    both = Parameter("both", default=2, required=True, type=int)
    assert both.resolve(provided=False) == 2


def test_reserved_and_invalid_parameter_names():
    for name in RESERVED_PARAMETER_NAMES:
        with pytest.raises(ParameterError, match="reserved"):
            Parameter(name, default="x")
    with pytest.raises(ParameterError, match="reserved"):
        Parameter("max_workers", default=1)
    with pytest.raises(ParameterError):
        Parameter("1bad", default="x")
    with pytest.raises(ParameterError):
        Parameter("has space", default="x")
    with pytest.raises(ParameterError):
        Parameter("ok", default="x", unknown_option=True)
    with pytest.raises(ParameterError):
        Parameter("ok", default="x", type=list)


def test_json_type_defaults_and_coercion():
    p = Parameter("gdp", type=JSONType, default='{"US": 1939}')
    value = p.resolve(provided=False)
    assert value == {"US": 1939}
    # returned copies are independent
    value["US"] = 0
    assert p.resolve(provided=False) == {"US": 1939}

    assert p.coerce('{"US": 1, "FR": 2}') == {"US": 1, "FR": 2}
    assert p.coerce("[1, 2, 3]") == [1, 2, 3]
    with pytest.raises(ParameterError, match="invalid JSON"):
        p.coerce("{not json")

    with pytest.raises(ParameterError, match="not valid JSON"):
        Parameter("bad", type=JSONType, default="{oops")
    with pytest.raises(ParameterError, match="cannot infer"):
        Parameter("mapping", default={"a": 1})
    with pytest.raises(ParameterError, match="not JSON-serializable"):
        Parameter("bad2", type=JSONType, default=object())


def test_bool_parsing_and_errors():
    for raw in ("true", "True", "1", "yes", "Y", "on"):
        assert parse_bool(raw, "flag") is True
    for raw in ("false", "False", "0", "no", "N", "off"):
        assert parse_bool(raw, "flag") is False
    with pytest.raises(ParameterError):
        parse_bool("maybe", "flag")
    with pytest.raises(ParameterError):
        parse_bool(3, "flag")

    p = Parameter("flag", default=False)
    assert p.coerce("true") is True
    assert p.coerce(True) is True


def test_numeric_coercion_and_type_errors():
    pi = Parameter("count", type=int)
    pf = Parameter("lr", type=float)
    assert pi.coerce("42") == 42
    assert pf.coerce("0.25") == 0.25
    assert pf.coerce("2") == 2.0

    with pytest.raises(ParameterError, match="expected int"):
        pi.coerce("4.5")
    with pytest.raises(ParameterError, match="expected float"):
        pf.coerce("abc")
    with pytest.raises(ParameterError, match="expected int"):
        pi.coerce(None)

    # bool defaults cannot satisfy type=int
    with pytest.raises(ParameterError):
        Parameter("wrong", type=int, default=True)
    with pytest.raises(ParameterError):
        Parameter("wrong2", type=str, default=3)


def test_parse_parameter_values_maps_attr_and_cli_names():
    params = {
        "param": Parameter("myparam", default=1),
        "lr": Parameter("learning_rate", default=0.1),
        "flag": Parameter("flag", default=False),
    }
    resolved = parse_parameter_values(params, {"myparam": "5", "learning_rate": "0.5"})
    assert resolved == {"param": 5, "lr": 0.5, "flag": False}

    # attribute name works as an alias when it differs from the CLI name
    assert parse_parameter_values(params, {"param": "9"})["param"] == 9

    with pytest.raises(ParameterError, match="Unknown parameter"):
        parse_parameter_values(params, {"nope": "1"})
    with pytest.raises(ParameterError, match="required"):
        parse_parameter_values({"x": Parameter("x", required=True)}, {})
    with pytest.raises(ParameterError, match="more than once"):
        parse_parameter_values(params, {"myparam": "1", "param": "2"})


def test_format_help_and_has_default():
    p = Parameter("alpha", default=0.01, help="Learning rate")
    assert p.has_default
    text = p.format_help()
    assert "--alpha FLOAT" in text
    assert "default: 0.01" in text
    assert "Learning rate" in text

    req = Parameter("n", required=True, type=int, help="How many")
    assert "(required)" in req.format_help()
    assert Parameter("x", default=0).has_default is True  # falsy default still counts
