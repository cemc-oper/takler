import re
from typing import Optional

from lark import Lark, Transformer
from lark.exceptions import LarkError

from ..exceptions import ExpressionSyntaxError
from .expression_ast import (
    AstNodePath,
    AstOpEq,
    AstOpAnd,
    AstOpOr,
    AstOpGt,
    AstOpGe,
    AstOpLt,
    AstOpLe,
    AstMathAdd,
    AstNodeStatus,
    AstRoot,
    AstVariablePath,
    AstInteger,
)
from .state import NodeStatus


class ExpressionTransformer(Transformer):
    """
    Transform Lark tokens into takler expression AST.
    """

    def node_path(self, items) -> AstNodePath:
        """
        path for a Node, including Flow, NodeContainer and Task
        """
        return AstNodePath("".join(items))

    def variable_path(self, items) -> AstVariablePath:
        """
        path for a variable, include node and attribute
        """
        node = items[0]
        variable_name = items[2]
        return AstVariablePath(node=node, variable_name=variable_name)

    def pure_node_name(self, items) -> str:
        """
        a "true" node name, excluding ``.`` and ``..``.
        """
        return "".join(items)

    def dot(self, _) -> str:
        """
        node name for current node.
        """
        return "."

    def double_dot(self, _) -> str:
        """
        node name for parent node.
        """
        return ".."

    def st_complete(self, _) -> AstNodeStatus:
        """Node status: complete"""
        return AstNodeStatus(NodeStatus.complete)

    def st_aborted(self, _) -> AstNodeStatus:
        """Node status: complete"""
        return AstNodeStatus(NodeStatus.aborted)

    def st_active(self, _) -> AstNodeStatus:
        """Node status: active"""
        return AstNodeStatus(NodeStatus.active)

    def op_eq(self, _) -> AstOpEq:
        """Operator: equal (==)"""
        return AstOpEq()

    def op_gt(self, _) -> AstOpGt:
        """Operator: greater than (>)"""
        return AstOpGt()

    def op_ge(self, _) -> AstOpGe:
        """Operator: greater equal than (>=)"""
        return AstOpGe()

    def op_lt(self, _) -> AstOpLt:
        """Operator: less than (<)"""
        return AstOpLt()

    def op_le(self, _) -> AstOpLe:
        """Operator: less equal than (<=)"""
        return AstOpLe()

    def op_and(self, _) -> AstOpAnd:
        """Operator: and"""
        return AstOpAnd()

    def op_or(self, _) -> AstOpOr:
        """Operator: or"""
        return AstOpOr()

    def math_add(self, _) -> AstMathAdd:
        """Math: add"""
        return AstMathAdd()

    def event_set(self, _) -> AstInteger:
        """
        event is set.
        """
        return AstInteger(1)

    def event_unset(self, _) -> AstInteger:
        """
        event is unset
        """
        return AstInteger(0)

    def meter_value(self, s) -> AstInteger:
        """
        value of meter
        """
        return AstInteger(int(s[0]))

    def expression(self, s):
        """
        Top-level expression.
        """
        return s[0]

    def or_expr(self, s):
        """
        Logical OR expression.
        """
        if len(s) == 1:
            return s[0]
        s[1].left = s[0]
        s[1].right = s[2]
        return s[1]

    def and_expr(self, s):
        """
        Logical AND expression.
        """
        if len(s) == 1:
            return s[0]
        s[1].left = s[0]
        s[1].right = s[2]
        return s[1]

    def cmp_expr(self, s):
        """
        Comparison or math expression.
        """
        if len(s) == 1:
            return s[0]
        s[1].left = s[0]
        s[1].right = s[2]
        return s[1]


# Lark version of expression trigger parser.
trigger_parser: Lark = Lark(
    r"""
    !node_path: ("."|"..")?"/"node_name("/"node_name)*
    !variable_path: node_path":"variable_name

    op_eq.2: "==" | "eq"i
    op_gt.2: ">"
    op_ge.2: ">="
    op_lt.2: "<"
    op_le.2: "<="
    ?op_cmp: op_eq | op_gt | op_ge | op_lt | op_le

    op_and.2: "and"i
    op_or.2: "or"i

    math_add.2: "+"
    ?math_operator: math_add

    st_complete.2: "complete"i
    st_aborted.2: "aborted"i
    st_active.2: "active"i
    ?status: st_complete | st_aborted | st_active

    event_set.2: "set"i
    event_unset.2: "unset"i
    ?event_value: event_set|event_unset

    meter_value: NUMBER

    ?node_name: pure_node_name | dot | double_dot
    dot: "."
    double_dot: ".."
    !pure_node_name: (LETTER|DIGIT)("_"|LETTER|DIGIT)*
    ?variable_name: CNAME

    ?expression: or_expr
    or_expr: and_expr | or_expr op_or and_expr
    and_expr: cmp_expr | and_expr op_and cmp_expr
    cmp_expr: primary | primary op_cmp cmp_rhs | primary math_operator primary
    ?cmp_rhs: status | event_value | meter_value | primary
    ?primary: variable_path | node_path | "(" expression ")"

    %import common.CNAME
    %import common.DIGIT
    %import common.LETTER
    %import common.WORD
    %import common.WS
    %import common.NUMBER
    %ignore WS
""",
    start="expression",
)


# The checkpoint reader and strict imports share one grammar and transformer.
# This is a dispatch hint, never validation. In particular a keyword embedded
# in a path can have another tokenization with the original Earley parser.
_lalr = Lark(trigger_parser.source_grammar, start="expression", parser="lalr")
_comparison = re.compile(r"[\w./:]+[ \t]*(?:==|[<>]=?)[ \t]*\w+", re.ASCII)
_keyword = re.compile("and|or|eq", re.ASCII | re.IGNORECASE)


def _parse_lalr(text: str) -> AstRoot:
    return ExpressionTransformer().transform(_lalr.parse(text))


def _position_of(exc: BaseException, attribute_name: str) -> Optional[int]:
    """
    Read a position attribute reported by the underlying parser.

    ``lark``'s ``UnexpectedInput`` subclasses carry ``line`` / ``column``, while
    other ``LarkError`` subclasses do not. ``UnexpectedEOF`` sets both to the
    sentinel ``-1`` because the position is unknown. Anything that is not a
    1-based position means "not reported" and maps to ``None``.
    """
    value = getattr(exc, attribute_name, None)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        return None
    return value


def parse_trigger(trigger_text: str) -> AstRoot:
    """
    Parse trigger expression string and return expression's AST.

    Parameters
    ----------
    trigger_text
        trigger expression string

    Returns
    -------
    AstRoot

    Raises
    ------
    ExpressionSyntaxError
        If ``trigger_text`` does not conform to the trigger syntax. The original
        expression is available as ``expression``, and the position reported by
        the underlying parser as ``line`` / ``column`` (``None`` when the
        underlying parser reports no position).
    """
    if (
        isinstance(trigger_text, str)
        and _comparison.fullmatch(trigger_text)
        and not _keyword.search(trigger_text)
    ):
        try:
            return _parse_lalr(trigger_text)
        except LarkError:
            # Keep the same exception class, cause and input position.
            pass
    return _parse_general(trigger_text)


def _parse_general(trigger_text: str) -> AstRoot:
    try:
        tree = trigger_parser.parse(trigger_text)
        expression_ast = ExpressionTransformer().transform(tree)
    except LarkError as exc:
        raise ExpressionSyntaxError(
            f"invalid trigger expression {trigger_text!r}: {exc}",
            expression=trigger_text,
            line=_position_of(exc, "line"),
            column=_position_of(exc, "column"),
        ) from exc
    return expression_ast
