"""Strict imports and local expressions must build the same independent ASTs."""

from hypothesis import given, strategies as st
from lark.exceptions import LarkError
import pytest

from takler.core import expression_parser as grammar
from takler.exceptions import ExpressionSyntaxError


def reference(text):
    return grammar.ExpressionTransformer().transform(grammar.trigger_parser.parse(text))


@st.composite
def comparisons(draw):
    name = st.from_regex(r"[a-zA-Z0-9][a-zA-Z0-9_]{0,10}", fullmatch=True)
    path = (
        draw(st.sampled_from(["", ".", ".."]))
        + "/"
        + "/".join(draw(st.lists(name, min_size=1, max_size=4)))
    )
    if draw(st.booleans()):
        path += ":" + draw(
            st.from_regex(r"[a-zA-Z_][a-zA-Z0-9_]{0,10}", fullmatch=True)
        )
    op = draw(st.sampled_from(["==", "<", ">", "<=", ">="]))
    value = draw(
        st.one_of(
            st.integers(min_value=0, max_value=10**20).map(str),
            st.sampled_from(["complete", "active", "Aborted", "set", "UNSET"]),
        )
    )
    space = st.sampled_from(["", " ", "   ", "\t", "\n"])
    return path + draw(space) + op + draw(space) + value


@given(comparisons())
def test_literal_comparisons_match_the_original_grammar(text):
    expected = reference(text)
    result = grammar.parse_trigger(text)
    assert result == expected
    if hasattr(expected.left, "variable_name"):
        token = result.left.variable_name
        other = expected.left.variable_name
        assert type(token) is type(other)
        assert token.type == other.type
        assert (token.start_pos, token.line, token.column, token.end_pos) == (
            other.start_pos,
            other.line,
            other.column,
            other.end_pos,
        )


@pytest.mark.parametrize(
    "text",
    ["/f/source:step >= 100000", "./task == complete", "/t:event == set"],
)
def test_common_import_uses_the_shared_grammar_without_reusing_an_ast(
    monkeypatch, text
):
    expected = reference(text)

    def unexpected(*args):
        raise AssertionError("fell back for a literal comparison")

    monkeypatch.setattr(grammar.trigger_parser, "parse", unexpected)
    a = grammar.parse_trigger(text)
    b = grammar.parse_trigger(text)
    assert a == b == expected
    assert a is not b and a.left is not b.left and a.right is not b.right


@pytest.mark.parametrize(
    "text",
    [
        "/f/task eq complete",
        "/f/aand/b == complete",
        "/f/aor/b == complete",
        "/f/task == active and ./s:m > 0",
        "(/a == active or /b == aborted) and /c == complete",
    ],
)
def test_keyword_ambiguities_keep_original_parser(monkeypatch, text):
    expected = reference(text)
    seen = []
    parse = grammar.trigger_parser.parse

    def observed(value):
        seen.append(value)
        return parse(value)

    monkeypatch.setattr(grammar.trigger_parser, "parse", observed)
    assert grammar.parse_trigger(text) == expected
    assert seen == [text]


@pytest.mark.parametrize(
    "text", ["/task >= ", "/f/t:m >= 1.5", "/t ==\n ???", "/t:s >< 12", "/t:s >= x"]
)
def test_invalid_comparisons_preserve_the_original_diagnostic(text):
    with pytest.raises(LarkError) as original:
        reference(text)
    with pytest.raises(ExpressionSyntaxError) as actual:
        grammar.parse_trigger(text)
    error = actual.value
    assert error.expression == text
    assert error.line == grammar._position_of(original.value, "line")
    assert error.column == grammar._position_of(original.value, "column")
    assert type(error.__cause__) is type(original.value)
    assert str(error.__cause__) == str(original.value)
