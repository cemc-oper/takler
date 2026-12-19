"""Read-only definition and Shell preview. This module is never on the submit path."""

from takler.tasks.shell import ShellScriptTask

from ._definition import inspect_definition
from ._report import Finding, Findings, Issue, JobCheck, PreflightReport
from ._sources import Sources
from ._templates import check_job

__all__ = ["preflight", "Finding", "JobCheck", "PreflightReport"]


def preflight(source, *, template_roots) -> PreflightReport:
    """Check a trusted builtin Flow/Bunch or a v1 document without creating jobs.

    Supply a directory or a list/tuple of authorized directories. Relative paths
    use the current working directory. Symlinks and dynamic Jinja are excluded.
    Only an explicit pass covers all checks. Sizes use synthetic runtime values
    and cannot establish that an external job exists or will be accepted.
    """
    findings = Findings()
    definition, nodes = inspect_definition(source, findings)
    jobs = []
    inputs = None
    if definition is not None:
        try:
            sources = Sources(template_roots, definition)
        except Issue as exc:
            findings.add("/", "template_roots", exc)
        except (ValueError, OSError):
            findings.add("/", "template_roots", Issue("invalid_path"))
        else:
            for node in nodes.values():
                if type(node) is ShellScriptTask:
                    checked = check_job(node, sources, findings)
                    if checked is not None:
                        jobs.append(checked)
            inputs = sources.digest
    return PreflightReport(
        definition,
        inputs,
        len(nodes),
        tuple(jobs),
        tuple(findings.problems),
        tuple(findings.unverified),
    )
