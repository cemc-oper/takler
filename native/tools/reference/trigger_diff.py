"""Shrink syntax, binding and evaluation differences against the frozen engine."""

import argparse
import json
from collections import Counter
from pathlib import Path
import subprocess

from hypothesis import given, settings, strategies as st

from triggers import definition, observe

PATH = st.sampled_from(
    [
        "./a",
        "../y",
        "../g/a",
        "./a:flag",
        "./a:e",
        "./a:both",
        "./a:x",
        "./a:nil",
        "./a:tag",
        "./a:step",
        "./a:ratio",
        "/f/g:YMD",
        "./a:missing",
        "./00_task:__flag",
        "/other/final",
        "./gone",
        "./a:YMD",
    ]
)
RHS = PATH | st.sampled_from(
    [
        "active",
        "aborted",
        "Complete",
        "SET",
        "unset",
        "0",
        "0003",
        "4",
        "9007199254740993",
        "18446744073709551616",
        "9" * 60,
        "queued",
        "3.0",
        "-1",
    ]
)
OP = st.sampled_from(["==", "EQ", ">=", "<", ">", "<=", "+", "!=", "="])
SPACE = st.sampled_from(["", " ", "  ", "\n", "\t"])
SEP = st.sampled_from([" and ", " Or ", "AND", "or", " && "])


@st.composite
def atom(draw):
    a, b = draw(PATH), draw(RHS)
    if draw(st.integers(0, 4)) == 1:
        a = f"({a} + {draw(PATH)})"
    return a + draw(SPACE) + draw(OP) + draw(SPACE) + b


EXPRESSION = st.recursive(
    atom() | PATH,
    lambda inner: st.one_of(
        inner.map(lambda s: f"({s})"),
        st.builds(lambda a, op, b: a + op + b, inner, SEP, inner),
    ),
    max_leaves=5,
)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        "--mismatch",
        type=Path,
        help="Private file for the minimized failure, only written on a mismatch",
    )
    ap.add_argument("--cases", type=int, default=1000)
    options = ap.parse_args()
    counts = Counter()
    doc = definition()
    with subprocess.Popen(
        ["native/target/debug/examples/trigger_trace"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as proc:
        print(json.dumps(doc), file=proc.stdin, flush=True)

        @settings(max_examples=options.cases, deadline=None, derandomize=True)
        @given(EXPRESSION, st.booleans())
        def check(text, complete):
            expected = observe(doc, text, complete)
            print(json.dumps([text, complete]), file=proc.stdin, flush=True)
            actual = json.loads(proc.stdout.readline())
            if expected != actual and options.mismatch:
                options.mismatch.write_text(
                    json.dumps(dict(expected=expected, actual=actual), indent=2) + "\n"
                )
            assert expected == actual, (expected, actual)
            counts.update(
                k for k in ("syntax", "binding", "error", "value") if k in expected
            )

        check()
    assert proc.returncode == 0
    print(counts.total(), dict(counts))


if __name__ == "__main__":
    main()
