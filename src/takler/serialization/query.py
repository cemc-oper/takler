"""Allowlisted, read-only projection of live scheduler state for show."""

from pathlib import Path

from takler.core import Bunch, Flow, Task
from takler.core.calendar import Calendar
from takler.query import REDACTED, SENSITIVE_PARAMETERS
from takler.schema import DefinitionError
from takler.serialization.registry import get_registry
from takler.tasks.shell.shell_script_task import ShellScriptTask


def query_node_type(node):
    """Return public labels without calling a plugin query or execution codec."""
    try:
        entry = get_registry().by_type(type(node))
        return entry.kind, entry.type_id
    except DefinitionError:
        kind = (
            "bunch"
            if isinstance(node, Bunch)
            else "flow"
            if isinstance(node, Flow)
            else "task"
            if isinstance(node, Task)
            else "container"
        )
        return kind, type(node).__name__


def query_hidden_parameters(redacted_parameters=()):
    extra = {name.lower() for name in redacted_parameters}
    return SENSITIVE_PARAMETERS | extra if extra else SENSITIVE_PARAMETERS


def _project_tree(node, project):
    # Keep recursion out of the per-call closure. Even a shallow version
    # capture would otherwise retain its context until cyclic collection.
    result = project(node)
    if isinstance(node, Bunch):
        result["flows"] = [_project_tree(flow, project) for flow in node.flows.values()]
    else:
        result["children"] = [_project_tree(child, project) for child in node.children]
    return result


def project_show(bunch, redacted_parameters=(), server_status=None, *, shallow=False):
    hidden = query_hidden_parameters(redacted_parameters)

    def project(node):
        # Registrations supply labels only. Never invoke definition/runtime
        # exporters or constructors, which may expose private plugin fields.
        kind, type_id = query_node_type(node)
        result = {
            "name": node.name,
            "type_id": type_id,
            "node_kind": kind,
            "state": {
                "status": node.state.node_status.value,
                "suspended": node.state.suspended,
            },
        }
        redacted = set()

        def parameters(values):
            out = []
            for name, value in values.items():
                if name.lower() in hidden:
                    value = REDACTED
                    redacted.add(name)
                elif isinstance(value, Path):
                    value = str(value)
                out.append({"name": name, "value": value})
            return out

        result["user_parameters"] = parameters(
            {k: p.value for k, p in node.user_parameters.items()}
        )
        generated = {}
        if isinstance(node, Bunch):
            result["server_state"] = node.server_state.to_dict()
            result["server_status"] = server_status or {
                **result["server_state"],
                "message": "",
                "last_checkpoint_at": None,
                "restore_summary": None,
            }
            generated.update(
                {
                    name: p.value
                    for name, p in node.server_config.generated_parameters().items()
                }
            )
        if node.repeat is not None:
            r = node.repeat.r
            generated[r.name] = r.value
            result["repeat"] = {
                "r": {
                    "name": r.name,
                    "value": REDACTED if r.name.lower() in hidden else r.value,
                    "start_date": str(r.start_date),
                    "end_date": str(r.end_date),
                    "step": r.step,
                }
            }
        if isinstance(node, Flow):
            result["definition_generation"] = node.definition_generation
            result["begun"] = node.begun
            result["calendar"] = Calendar.to_dict(node.calendar)
            generated.update(
                DATE=node.calendar.flow_time.strftime("%Y-%m-%d")
                if node.calendar.flow_time
                else None,
                TIME=node.calendar.flow_time.strftime("%H:%M")
                if node.calendar.flow_time
                else None,
            )
        if isinstance(node, Task):
            result.update(
                task_id=node.task_id,
                try_no=node.try_no,
                attempt_id=node.attempt_id,
                definition_generation=node.definition_generation,
                submitted_at=node.submitted_at,
                started_at=node.started_at,
                ended_at=node.ended_at,
                aborted_reason=node.aborted_reason.replace(node.job_password, REDACTED)
                if node.aborted_reason and node.job_password
                else node.aborted_reason,
                submission_unknown_reason=(
                    node.submission_unknown_reason.replace(node.job_password, REDACTED)
                    if node.submission_unknown_reason and node.job_password
                    else node.submission_unknown_reason
                ),
            )
            hide_home = "takler_home" in hidden
            has_attempt = node.attempt_id is not None
            result["job_path"] = (
                None
                if not has_attempt or hide_home or "takler_job" in hidden
                else node.job_path
            )
            result["jobout_path"] = (
                None
                if not has_attempt or hide_home or "takler_jobout" in hidden
                else node.jobout_path
            )
            result["orvix_info_path"] = (
                None
                if not has_attempt or hide_home or "takler_job" in hidden
                else node.orvix_info_path
            )
            generated.update(
                TASK=node.name,
                TAKLER_NAME=node.node_path,
                TAKLER_RID=node.task_id,
                TAKLER_ATTEMPT_ID=node.attempt_id,
                TAKLER_TRY_NO=node.try_no,
            )
        if isinstance(node, ShellScriptTask):
            result["script_path"] = (
                str(node.script_path) if node.script_path is not None else None
            )
            if "takler_script" in hidden:
                result["script_path"] = REDACTED
            generated["TAKLER_SCRIPT"] = result["script_path"]
            home = node.find_parent_parameter("TAKLER_HOME")
            if "takler_home" in hidden:
                generated.update(TAKLER_JOB=REDACTED, TAKLER_JOBOUT=REDACTED)
                redacted.update(("TAKLER_JOB", "TAKLER_JOBOUT"))
            elif home is not None and home.value is not None:
                suffix = node.attempt_id or str(node.try_no)
                generated["TAKLER_JOB"] = node.job_path or str(
                    Path(f"{home.value}{node.node_path}.job{suffix}").absolute()
                )
                generated["TAKLER_JOBOUT"] = node.jobout_path or str(
                    Path(f"{home.value}{node.node_path}.{suffix}").absolute()
                )
        result["generated_parameters"] = parameters(generated)
        result["redacted_parameters"] = sorted(redacted)
        for key, expression in (
            ("trigger", node.trigger_expression),
            ("complete_trigger", node.complete_trigger_expression),
        ):
            if expression is not None:
                result[key] = expression.expression_str
        result["events"] = [{"name": e.name, "value": e.value} for e in node.events]
        result["meters"] = [
            {
                "name": m.name,
                "min_value": m.min_value,
                "max_value": m.max_value,
                "value": m.value,
            }
            for m in node.meters
        ]
        result["limits"] = [
            {"name": limit.name, "value": limit.value, "limit": limit.limit}
            for limit in node.limits
        ]
        result["in_limit_manager"] = {
            "in_limit_list": [
                {
                    "limit_name": limit.limit_name,
                    "tokens": limit.tokens,
                    "node_path": limit.node_path,
                }
                for limit in node.in_limit_manager.in_limit_list
            ]
        }
        result["times"] = [{"time": t.time.strftime("%H:%M")} for t in node.times]
        return result

    return project(bunch) if shallow else _project_tree(bunch, project)
