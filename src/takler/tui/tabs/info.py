"""Info tab: show every attribute the snapshot has for the selected node."""

from __future__ import annotations

from typing import Optional

from rich.text import Text
from textual.app import ComposeResult
from textual.containers import VerticalScroll
from textual.widgets import Static

from ..show_parser import NodeInfo, ShowSnapshot
from ..monitor import MonitorTuiView
from ..state_style import state_block, style_for
from ._preview import preview


def _state_text(node: NodeInfo) -> Text:
    text = state_block(node.state, suspended=node.suspended)
    style = style_for(node.state)
    if node.suspended:
        text.append(f"suspend ({node.state})", style=f"italic {style}")
    else:
        text.append(node.state, style=style)
    if node.submission_unknown:
        text.append("; submission unknown", style="bold red")
    return text


class InfoTab(VerticalScroll):
    """Render a node's full set of attributes (mirrors ``show --show-all``)."""

    DEFAULT_CSS = """
    InfoTab { padding: 1 2; }
    InfoTab Static { width: 100%; }
    """

    def __init__(self) -> None:
        super().__init__(id="tab-info")
        self._body = Static(Text("(no node selected)", style="dim"), id="info-body")

    def compose(self) -> ComposeResult:
        yield self._body

    def show_node(
        self,
        node: Optional[NodeInfo],
        snapshot: Optional[ShowSnapshot] = None,
    ) -> None:
        if node is None:
            self._body.update(Text("(no node selected)", style="dim"))
            return

        text = Text()
        if snapshot is not None and snapshot.service is not None:
            service = snapshot.service
            text.append("Service: ", style="bold")
            text.append(service.status)
            if service.reason:
                text.append(f" ({service.reason})")
            text.append("\n")
            if service.causes:
                text.append(f"Halt causes: {', '.join(service.causes)}\n")
            if service.last_checkpoint_at:
                text.append(f"Last checkpoint: {service.last_checkpoint_at}\n")
            if service.restore_summary:
                summary = service.restore_summary
                source = summary.get("source", "unknown")
                fallback = " (fallback)" if summary.get("fallback") else ""
                text.append(f"Recovery: {source} snapshot{fallback}\n")
                if summary.get("saved_at"):
                    text.append(f"Snapshot saved: {summary['saved_at']}\n")
                text.append(
                    f"Restored: {summary.get('flow_count', '?')} flows, "
                    f"{summary.get('node_count', '?')} nodes, "
                    f"{summary.get('in_flight_count', '?')} in flight\n"
                )
            if service.message:
                text.append(f"Service message: {service.message}\n")
            text.append("\n")
        text.append("Path:    ", style="bold")
        text.append(f"{node.path}\n")
        text.append("Class:   ", style="bold")
        text.append(f"{node.class_name or '?'}\n", style="dim")
        text.append("State:   ", style="bold")
        text.append(_state_text(node))
        text.append("\n")
        text.append("Children: ", style="bold")
        text.append(f"{len(node.children)}\n")

        if isinstance(snapshot, MonitorTuiView):
            record = snapshot.query.nodes[node.path]
            groups = record.groups
            if record.definition_generation:
                text.append(f"Generation  {record.definition_generation}\n")
            for note in snapshot.scheduling(node.path):
                text.append(note + "\n", style="yellow" if "Waiting" in note else "dim")
            if record.extension:
                text.append("\nPublic extension\n", style="bold")
                for name, value in record.extension.items():
                    text.append(f"  {name} = {preview(str(value))}\n")
            runtime = groups["runtime"]
            if runtime["calendar"]:
                text.append(f"Flow time  {runtime['calendar']['flow_time']}\n")
            if runtime["trigger_free"] or runtime["complete_trigger_free"]:
                text.append(
                    f"Dependencies released  run {runtime['trigger_free']} · completion {runtime['complete_trigger_free']}\n"
                )
            if runtime["time_free"]:
                text.append(f"Time releases  {preview(str(runtime['time_free']))}\n")
            for label, key in (("Job", "job_ref"), ("Output", "jobout_ref")):
                ref = groups["artifacts"][key]
                if ref:
                    text.append(f"{label} reference  {ref['origin']}\n")

        if node.node_kind == "task":
            for label, value in (
                ("Attempt ID", node.attempt_id or "none"),
                ("RID", node.task_id or "unknown"),
                ("Try number", node.try_no),
                ("Submitted", node.submitted_at),
                ("Started", node.started_at),
                ("Ended", node.ended_at),
                ("Failure reason", node.aborted_reason),
                ("Submission result", node.submission_unknown_reason),
                ("Job script", node.job_path),
                ("Job output", node.jobout_path),
                ("orvix info", node.orvix_info_path),
                ("Script path", node.script_path),
            ):
                if value is not None:
                    text.append(f"{label}: {value}\n")

        if node.generated_parameters:
            text.append("\nGenerated parameters\n", style="bold underline")
            for name, value in sorted(node.generated_parameters.items()):
                text.append(f"  {name} = {preview(value)}\n")

        if node.trigger:
            text.append("\nTrigger\n", style="bold underline")
            text.append(f"  {preview(node.trigger)}\n")

        if node.complete_trigger:
            text.append("\nComplete trigger\n", style="bold underline")
            text.append(f"  {preview(node.complete_trigger)}\n")

        if node.repeat:
            text.append("\nRepeat\n", style="bold underline")
            text.append(f"  {preview(node.repeat)}\n")

        if node.times:
            text.append("\nTime\n", style="bold underline")
            for t in node.times:
                text.append(f"  {t}\n")

        if node.limits:
            text.append("\nLimits\n", style="bold underline")
            for name, value in node.limits:
                text.append(f"  {name} [{value}]\n")

        if node.in_limits:
            text.append("\nIn-limits\n", style="bold underline")
            for name, tokens, ref in node.in_limits:
                line = f"  {name}"
                if tokens != 1:
                    line += f"  tokens={tokens}"
                if ref:
                    line += f"  via {ref}"
                text.append(line + "\n")

        if node.events:
            text.append("\nEvents\n", style="bold underline")
            for name, value in node.events:
                style = "green" if value == "set" else "dim"
                text.append(f"  {name} [")
                text.append(value, style=style)
                text.append("]\n")

        if node.meters:
            text.append("\nMeters\n", style="bold underline")
            for name, mn, mx, value in node.meters:
                text.append(f"  {name} {mn}..{mx} [")
                text.append(value, style="bold")
                text.append("]\n")

        if node.user_parameters:
            text.append("\nUser parameters\n", style="bold underline")
            for k, v in sorted(node.user_parameters.items()):
                text.append(f"  {k} = ")
                text.append(preview(v), style="cyan")
                text.append("\n")

        # Show inherited parameters (parents) so the picture matches the
        # actual runtime lookup.
        if snapshot is not None:
            inherited = snapshot.inherited_parameters(node.path)
            if inherited:
                text.append("\nInherited parameters\n", style="bold underline")
                for k, v in sorted(inherited.items()):
                    text.append(f"  {k} = {preview(v)}\n", style="dim cyan")

        self._body.update(text)
