"""Check the tutorial templates or an explicit v1 definition without making a job."""

import argparse
from pathlib import Path

from takler.core import Flow
from takler.preflight import preflight
from takler.tasks.shell import ShellScriptTask


def tutorial(home):
    flow = Flow("test")
    flow.add_parameter("TAKLER_HOME", str(home))
    flow.add_task(ShellScriptTask("t1", home / "test" / "task1.takler"))
    return flow


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--definition", type=Path, help="trusted local JSON file")
    parser.add_argument(
        "--root", type=Path, action="append", help="allowed template directory"
    )
    args = parser.parse_args()
    if args.definition is None and not args.root:
        home = Path(__file__).resolve().parents[1] / "getting_started"
        source = tutorial(home)
        roots = [home / "test"]
    elif args.definition and args.root:
        try:
            source = args.definition.read_bytes()
        except OSError:
            parser.error("cannot read the definition file")
        roots = args.root
    else:
        parser.error("provide both --definition and --root, or neither")

    report = preflight(source, template_roots=roots)
    print(report.status, f"nodes={report.node_count}", f"jobs={len(report.jobs)}")
    print("definition", report.definition_sha256, "inputs", report.input_sha256)
    for job in report.jobs:
        print(
            job.node, job.script_bytes, job.command_bytes, "assumed", *job.assumptions
        )
    for label, issues in (
        ("failed", report.problems),
        ("unverified", report.unverified),
    ):
        for issue in issues:
            print(label, issue.node, issue.field, issue.code, issue.line)
    return {"passed": 0, "failed": 1, "unverified": 3}[report.status]


if __name__ == "__main__":
    raise SystemExit(main())
