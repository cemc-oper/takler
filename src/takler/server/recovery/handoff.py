"""Offline, read-only comparison of a stopped source with a pinned target.

This module neither starts a scheduler nor acquires submission authority.
Run on isolated private copies, then repeat against the originals with
the returned revision while the source and the executor are still fenced.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from hashlib import sha256
import json
from pathlib import Path
import re

from takler.core import Bunch
from ..checkpoint import (
    CheckpointManager,
    CheckpointRestoreError,
    MAX_CHECKPOINT_OUTPUT_BYTES,
)
from ..connect_config import RecoverySettings
from ._handoff_builds import releases
from .evidence import MAX_BYTES, read_history
from .ledger import Ledger
from .storage import EvidenceError, digest, private_read, require


@dataclass(frozen=True)
class Handoff:
    status: str
    source_api: int
    target_api: int
    target_build: str
    selected: str = ""
    sha256: str = ""
    scope: str = ""
    in_flight: int = 0
    pending: int = 0
    blockers: tuple[str, ...] = ()
    evidence: str = ""
    first: int = 1
    through: int = 0
    revision: str = ""


@dataclass(frozen=True, kw_only=True)
class ReleaseHandoff(Handoff):
    source_build: str
    source_release: str
    target_release: str


def _checksum(path, limit):
    try:
        return sha256(private_read(path, limit)).hexdigest()
    except FileNotFoundError:
        return ""


def check(
    checkpoint: Path,
    source: RecoverySettings,
    *,
    source_api: int,
    target_api: int,
    target_build: str,
    source_stopped: bool,
    final_saved: bool,
    expected: str | None = None,
    source_build: str | None = None,
    source_manifest: Path | None = None,
    target_manifest: Path | None = None,
) -> Handoff:
    """Keep API 9 transfers unchanged. Two API 10 endpoints need both release pins."""
    refused = Handoff(
        "blocked", source_api, target_api, "", blockers=("incompatible_target",)
    )
    if (
        type(source_api) is not int
        or type(target_api) is not int
        or not isinstance(target_build, str)
        or not re.fullmatch("[a-f0-9]{64}", target_build)
    ):
        return refused
    base = dict(source_api=source_api, target_api=target_api, target_build=target_build)
    response = Handoff
    if source_api == target_api == 10:
        direction = releases(
            source_manifest, source_build, target_manifest, target_build
        )
        if direction is None:
            return refused
        base.update(
            source_build=source_build,
            source_release=direction[0],
            target_release=direction[1],
        )
        response = ReleaseHandoff
    elif (source_api, target_api) not in ((9, 10), (10, 9)) or any(
        value is not None for value in (source_build, source_manifest, target_manifest)
    ):
        return refused
    manager = CheckpointManager(
        Bunch(), checkpoint_file=checkpoint.absolute(), expect_recovery=True
    )

    # No recovery configuration is attached to the manager. It cannot create
    # a startup ledger or update the operation files during this inspection.
    def inputs():
        return (
            _checksum(manager.checkpoint_file, MAX_CHECKPOINT_OUTPUT_BYTES),
            _checksum(manager.backup_file, MAX_CHECKPOINT_OUTPUT_BYTES),
            _checksum(Path(source.receipt_file), MAX_BYTES),
        )

    try:
        files = inputs()
        manager.restore()
        selected = manager.recovery_source
        require(
            files[int(selected.source == "backup")] == selected.sha256, "source_changed"
        )
        ledger = Ledger(manager.operations_file, source, manager.instance)
        ledger.load()
        manager.ledger = ledger
        history = read_history(source, settled=ledger.settled())
        view = manager._manifest(history)
        problems = set(view.issues)
        if source_stopped is not True:
            problems.add("source_not_stopped")
        if final_saved is not True:
            problems.add("final_save_unknown")
        if manager.checkpoint_failure_reason:
            problems.add("checkpoint_failed")
        if source_api == 10 and not ledger.checksum:
            problems.add("record_missing")
        if ledger.verify() or files != inputs():
            problems.add("source_changed")
        resolved = ledger.resolved()
        if any(
            (item, proof) not in resolved
            for item, proof, _ in ledger.resolution_intents()
        ):
            problems.add("resolution_pending")
        # Manager sessions are deliberately unique. Repeated inspections bind
        # only stable file bytes, executor facts, process checks and target.
        revision = digest(
            [
                base,
                files,
                selected.source,
                ledger.scope,
                ledger.checksum,
                source_stopped,
                final_saved,
                sorted(problems),
                history.revision,
                [asdict(entry) for entry in view.entries],
            ]
        )
        if expected is not None and revision != expected:
            problems.add("stale_check")
        status = "blocked" if problems else "eligible"
        if view.unresolved:
            differences = {entry.reason for entry in view.entries if entry.unresolved}
            if (
                not problems
                and target_api == 10
                and differences
                <= {
                    "missing_attempt",
                    "missing_definition",
                    "missing_terminal",
                    "no_receipt",
                    "terminal",
                    "not_started",
                    "start_unverified",
                    "verify_result",
                }
            ):
                status = "protected_only"
            else:
                status = "blocked"
            problems.update(differences)
        return response(
            status,
            **base,
            selected=selected.source,
            sha256=selected.sha256,
            scope=ledger.scope,
            in_flight=manager.restore_summary["in_flight_count"],
            pending=view.unresolved,
            blockers=tuple(sorted(problems)),
            evidence=history.revision,
            through=history.through,
            revision=revision,
        )
    except (CheckpointRestoreError, OSError, ValueError) as exc:
        code = exc.code if isinstance(exc, EvidenceError) else "unreadable_source"
        return response("blocked", **base, blockers=(code,))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkpoint", required=True, type=Path)
    parser.add_argument("--receipt-file", required=True)
    parser.add_argument("--scope", required=True)
    parser.add_argument("--cancel-directory")
    parser.add_argument("--submitter", required=True)
    parser.add_argument("--source-api", type=int, required=True)
    parser.add_argument("--target-api", type=int, required=True)
    parser.add_argument("--target-build", required=True)
    parser.add_argument("--source-build")
    parser.add_argument("--source-manifest", type=Path)
    parser.add_argument("--target-manifest", type=Path)
    parser.add_argument("--source-stopped", action="store_true")
    parser.add_argument("--final-saved", action="store_true")
    parser.add_argument("--expected")
    fields = vars(parser.parse_args(argv))
    try:
        source = RecoverySettings(
            **{
                key: fields.pop(key)
                for key in ("receipt_file", "scope", "submitter", "cancel_directory")
            }
        )
    except ValueError:
        parser.error("invalid source configuration")
    verdict = check(source=source, **fields)
    print(json.dumps(asdict(verdict), separators=(",", ":")))
    return {"eligible": 0, "protected_only": 1, "blocked": 3}[verdict.status]


if __name__ == "__main__":
    raise SystemExit(main())
