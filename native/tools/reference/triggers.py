"""Freeze trigger syntax, binding and execution as three independent checks."""

import argparse
import json
from pathlib import Path

from takler.core import Bunch, NodeStatus, RepeatDate
from takler.core.expression_ast import (
    AstInteger,
    AstNodePath,
    AstNodeStatus,
    AstRoot,
    AstVariablePath,
)
from takler.core.expression_parser import parse_trigger
from takler.exceptions import ExpressionSyntaxError
from takler.schema import DefinitionError
from takler.serialization.builder import bind_expressions, build_definition
from takler.serialization.definition import export_definition

REFERENCE = "16e11efc9b09c70f59d56f4f0bb162095216852f"
FIXTURE = Path("native/tests/fixtures/triggers.json")
TARGET = "/f/g/x"
CASES = [
    "./a == complete",
    "./a EQ ABORTED",
    "./a==Active",
    "./a == ./a",
    "./a < active",
    "./a >= complete",
    "./a == 0",
    "./a >= 1",
    "/other/final == complete",
    "../y == complete",
    "../g/a == ./a",
    "./a:e == SET",
    "./a:e == unset",
    "./a:both == set",
    "./a:step == 3",
    "./a:step > 2",
    "./a:step <= 3",
    "./a:step < 3",
    "./a:step >= 4",
    "./a:step == ./a:x",
    "./a:step == ./a:flag",
    "./a:step == ./a:tag",
    "./a:step < ./a:tag",
    "./a:x == 0003",
    "./a:ratio > 2",
    "./a:ratio < ./a:x",
    "./a:tag == ./a:tag",
    "./a:tag < ./a:other",
    "./a:nil == ./a:nil",
    "./a:flag == 1",
    "./a:flag >= unset",
    "/f/g:YMD == 20280228",
    "./a:YMD == 20280228",
    "./a:inherited == 7",
    "(/f/g/a:step + ./a:e) == 4",
    "(./a:tag + ./a:tag) == ./a:twice",
    "(./a:flag + ./a:ratio) > 3",
    "(./a:x + ./a:nil) == 1",
    "(./a == complete) == 0",
    "./a:step",
    "./a",
    "./a:step + ./a:x",
    "./a:step == 3 OR ./a:tag < 2",
    "./a:step == 4 and ./a:tag < 2",
    "./a:step == 3 OR ./a:step == 4 AND ./a == aborted",
    "(./a:step == 3 OR ./a:step == 4) AND ./a == aborted",
    "./a == aborted Or ./a == active oR ./a:e == set",
    "./a:step == 3 and\n ./a:e == set",
    " ./ a : step   ==  3 ",
    "./a:e==setand./a:step>=1",
    "./a:missing == 0",
    "./unknown == complete",
    "/missing/a == aborted",
    "./00_task:__flag == 1",
    "./g/../a == complete",
    "",
    " ",
    "bare == complete",
    "./a = complete",
    "./a == queued",
    "./a == submitted",
    "./a == unknown",
    "./a != active",
    "./a == ",
    "(./a == complete",
    "./a == complete)",
    "./a == active AND\nbad",
    "./a == active and",
    "./a:step == -1",
    "./a:step == 1.5",
    "./a:step == 3e0",
    "./a:step == 3 + 4",
    "./a:step + 3 == 6",
    "./a:step + ./a:x == 6",
    "./a:step == 3 == 3",
    "./a:step >= +3",
    "./a:step == 99999999999999999999999999999",
    "./a:step == 123abc",
    "3 == ./a:x",
    "./a:0x == 0",
    "./_a == complete",
    "./a-1 == complete",
    "./a == complete & ./a == aborted",
    "//a == complete",
    "./a:step == 3 || ./a",
]


def definition():
    b = Bunch()
    f = b.add_flow("f")
    f.add_parameter("inherited", 7)
    f.add_task("y").default_node_status = NodeStatus.complete
    g = f.add_container("g")
    g.add_repeat(RepeatDate("YMD", "20280228", "20280301"))
    a = g.add_task("a")
    a.add_event("e", True)
    a.add_event("both", True)
    a.add_meter("both", 0, 1)
    a.add_meter("step", 3, 9)
    a.add_parameter(
        {
            "x": 3,
            "flag": True,
            "ratio": 2.5,
            "tag": "a",
            "other": "b",
            "twice": "aa",
            "nil": None,
            "both": False,
        }
    )
    g.add_task("00_task").add_parameter("__flag", 1)
    g.add_task("x")
    b.add_flow("other").add_task("final").default_node_status = NodeStatus.complete
    return export_definition(b).model_dump(mode="json", exclude_defaults=True)


def shape(ast):
    if isinstance(ast, AstRoot):
        return [type(ast).__name__, shape(ast.left), shape(ast.right)]
    if isinstance(ast, AstNodePath):
        return ["node", ast.node_path]
    if isinstance(ast, AstVariablePath):
        return ["variable", ast.node.node_path, str(ast.variable_name)]
    if isinstance(ast, AstNodeStatus):
        return ["status", ast.node_status.name]
    if isinstance(ast, AstInteger):
        return ["integer", str(ast.number)]
    raise AssertionError(type(ast))


def observe(doc, text, complete=False):
    row = {"text": text, "complete": complete}
    try:
        row["ast"] = shape(parse_trigger(text))
    except ExpressionSyntaxError as error:
        assert error.expression == text
        return dict(row, syntax=[error.line, error.column])
    b = build_definition(doc)
    target = b.find_node(TARGET)
    (target.add_complete_trigger if complete else target.add_trigger)(text)
    try:
        bind_expressions(b)
    except DefinitionError as error:
        return dict(row, binding=error.code)
    for flow in b.flows.values():
        flow.begin()
    try:
        row["value"] = (
            target.evaluate_complete_trigger()
            if complete
            else target.evaluate_trigger()
        )
    except (NotImplementedError, TypeError) as error:
        row["error"] = type(error).__name__
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--write", action="store_true")
    options = parser.parse_args()
    doc = definition()
    node = build_definition(doc).find_node(TARGET)
    for add in (node.add_trigger, node.add_complete_trigger):
        add("./a == active")
        add("./a == complete or ./a == aborted")
        try:
            add("bad", parse=True)
        except ExpressionSyntaxError:
            pass
        else:
            raise AssertionError("invalid replacement accepted")
    for expr in (node.trigger_expression, node.complete_trigger_expression):
        assert expr.expression_str == "./a == complete or ./a == aborted"
        assert expr.ast is None
    cases = [observe(doc, text, i % 2 == 1) for i, text in enumerate(CASES)]
    capture = dict(reference=REFERENCE, owner=TARGET, definition=doc, cases=cases)
    if options.write:
        payload = json.dumps(capture)
        FIXTURE.write_text(payload.replace('}, {"text":', '},\n{"text":') + "\n")
    assert capture == json.loads(FIXTURE.read_text())
    print(
        len(cases),
        {
            k: sum(k in row for row in cases)
            for k in ("syntax", "binding", "error", "value")
        },
    )


if __name__ == "__main__":
    main()
