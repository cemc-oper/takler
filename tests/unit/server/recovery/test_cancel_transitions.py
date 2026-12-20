"""C01-C16, including out-of-order and repeated cancellation events."""

from uuid import uuid4

from hypothesis import given, strategies as st
import pytest

from takler.protocol.recovery_v1 import Cancel
from takler.server.recovery import cancellation as c
from takler.server.recovery.storage import EvidenceError

SESSION = str(uuid4())
OWNER = "b" * 64
BINDING = "e" * 64
PROOF = "d" * 64
FILE = "a" * 64
COMMAND = Cancel(
    op="cancel",
    version=1,
    operation=str(uuid4()),
    instance=SESSION,
    generation=str(uuid4()),
    attempt=str(uuid4()),
    path="/flow/task",
    reason="private operational reason",
)
TARGET = c.Target.of(COMMAND)


def request(cmd=COMMAND, state="submitted", current=TARGET, **kwargs):
    return c.register(
        cmd,
        **dict(
            dict(
                owner=OWNER,
                session=SESSION,
                current=current,
                state=state,
                operations={},
            ),
            **kwargs,
        ),
    )


@pytest.mark.parametrize(
    ("row", "options", "problem"),
    [
        ("C01", dict(current=None, state="queued"), "target_changed"),
        ("C10", dict(state="complete"), "target_changed"),
        ("C12", dict(session=str(uuid4())), "stale_session"),
        (
            "C12",
            dict(current=c.Target(TARGET.path, "old", TARGET.attempt)),
            "generation_conflict",
        ),
        (
            "C16",
            dict(current=c.Target(TARGET.path, TARGET.generation, "new")),
            "attempt_mismatch",
        ),
    ],
)
def test_bad_target(row, options, problem):
    with pytest.raises(EvidenceError, match=problem):
        request(**options)


@pytest.mark.parametrize(
    ("row", "state", "reply", "backend"),
    [
        ("C02", "submitted", None, "not_sent"),
        ("C03", "submitted", "unknown", "unknown"),
        ("C04", "submitted", None, "not_sent"),
        ("C05", "submitted", "accepted", "accepted"),
        ("C06", "active", "accepted", "accepted"),
        ("C07", "active", "rejected", "rejected"),
        ("C08", "active", "unknown", "unknown"),
    ],
)
def test_reply_does_not_settle(row, state, reply, backend):
    op = request(state=state)
    assert COMMAND.reason not in op.model_dump_json()
    if reply:
        op = c.acknowledge(c.claim(op, SESSION, BINDING), BINDING, reply)
    assert c.disposition(op)[0] == backend and op.after == state and not op.snapshot
    assert c.pending(op) == (reply != "rejected")
    with pytest.raises(EvidenceError, match="not_verifiable"):
        c.settle(op, TARGET, state="aborted", snapshot=FILE)
    if row == "C02":
        proven = c.observe(op, TARGET, action="not_started", proof=PROOF)
        assert (
            c.settle(proven, TARGET, state="aborted", snapshot=FILE).phase == "settled"
        )
    elif reply:
        assert (
            not c.pending(op)
            or c.observe(op, TARGET, action="not_started", proof=PROOF).phase
            == "conflict"
        )


def test_c09_retry_checks_principal_and_all_arguments_before_current_state():
    op = c.claim(request(), SESSION, BINDING)
    stored = {op.id: op}
    assert request(current=None, operations=stored, state="absent") == op
    assert request(session=str(uuid4()), operations=stored) == op
    for key in ("reason", "path", "attempt", "generation", "instance"):
        changed = COMMAND.model_copy(update={key: str(uuid4())})
        with pytest.raises(EvidenceError, match="operation_conflict"):
            request(changed, operations=stored)
    with pytest.raises(EvidenceError, match="operation_conflict"):
        request(owner="c" * 64, operations=stored)
    with pytest.raises(EvidenceError, match="already_pending"):
        request(
            COMMAND.model_copy(update={"operation": str(uuid4())}), operations=stored
        )


@pytest.mark.parametrize(
    ("child", "action", "state"),
    [
        ("complete", "complete", "complete"),
        ("abort", "abort", "aborted"),
        ("abort", "terminate", "aborted"),
    ],
)
def test_c11_acknowledge_report_before_independent_exit(child, action, state):
    accepted = c.acknowledge(
        c.claim(request(state="active"), SESSION, BINDING), BINDING, "accepted"
    )
    reported = c.report(accepted, TARGET, child)
    assert c.report(reported, TARGET, child) == reported and reported.after == "active"
    with pytest.raises(EvidenceError, match="operation_conflict"):
        c.report(reported, TARGET, "abort" if child == "complete" else "complete")
    contrary = c.observe(
        reported,
        TARGET,
        action="terminate" if child == "complete" else "complete",
        proof=PROOF,
        binding=BINDING,
    )
    assert contrary.phase == "conflict" and c.pending(contrary)
    op = c.observe(reported, TARGET, action=action, proof=PROOF, binding=BINDING)
    assert op.phase == "pending" and not op.snapshot
    end = c.settle(op, TARGET, state=state, snapshot=FILE)
    assert (
        not c.pending(end) and c.settle(end, TARGET, state=state, snapshot=FILE) == end
    )
    assert c.acknowledge(end, BINDING, "rejected") == end


def test_c13_to_c16_reboot_can_observe_but_never_acquire_send_permission():
    intent = request()
    sent = c.claim(intent, SESSION, BINDING)
    proof = c.observe(sent, TARGET, action="terminate", proof=PROOF, binding=BINDING)
    settled = c.settle(proof, TARGET, state="aborted", snapshot=FILE)
    for previous in (intent, sent, proof, settled):
        recovered = type(previous).model_validate_json(previous.model_dump_json())
        with pytest.raises(EvidenceError, match="stale_session"):
            c.claim(recovered, str(uuid4()), BINDING)
        with pytest.raises(EvidenceError, match="target_changed"):
            c.settle(
                recovered,
                c.Target(TARGET.path, TARGET.generation, "new"),
                state="aborted",
                snapshot=FILE,
            )
        assert request(operations={recovered.id: recovered}, current=None) == previous
        assert c.pending(recovered) == (previous != settled)
    with pytest.raises(EvidenceError, match="target_changed"):
        c.acknowledge(sent, "a" * 64, "accepted")
    assert (
        c.observe(sent, TARGET, action="terminate", proof=PROOF, binding="a" * 64).phase
        == "conflict"
    )


@given(
    st.lists(
        st.sampled_from(
            [
                "send",
                "accepted",
                "unknown",
                "rejected",
                "complete",
                "abort",
                "exit",
                "lost",
                "restart",
                "retry",
                "settle",
            ]
        ),
        max_size=60,
    )
)
def test_arbitrary_interleavings(events):
    op = request()
    session = SESSION
    sends = settlements = 0
    for event in events:
        before = op
        try:
            if event == "send":
                op = c.claim(op, session, BINDING)
                sends += 1
            elif event in ("accepted", "unknown", "rejected"):
                op = c.acknowledge(op, BINDING, event)
            elif event in ("complete", "abort"):
                op = c.report(op, TARGET, event)
            elif event == "exit":
                op = c.observe(
                    op, TARGET, action="complete", proof=PROOF, binding=BINDING
                )
            elif event == "lost":
                op = c.observe(op, TARGET, action="not_started", proof=PROOF)
            elif event == "settle":
                op = c.settle(
                    op,
                    TARGET,
                    state=c.OUTCOMES.get(op.action, "complete"),
                    snapshot=FILE,
                )
                settlements += int(not before.snapshot)
            elif event == "restart":
                session = str(uuid4())
            else:
                op = request(operations={op.id: op}, session=session)
        except EvidenceError:
            assert op == before
        if before.snapshot:
            assert op == before
        assert sends <= 1 and settlements <= 1
        assert c.Target.of(op) == TARGET and op.request == before.request
        if op.snapshot:
            assert (
                op.phase == "settled" and op.after == c.OUTCOMES[op.action] and op.proof
            )


def test_persistence_rejects_late_callbacks_and_proof_changes(lab):
    import asyncio

    lab.seed()
    ledger = lab.manager.ledger
    op = request(
        COMMAND.model_copy(update=dict(instance=lab.manager.instance)),
        session=lab.manager.instance,
    )
    send = c.claim(op, op.session, BINDING)
    answer = c.acknowledge(send, BINDING, "accepted")
    child = c.report(answer, TARGET, "complete")
    exit = c.observe(child, TARGET, action="complete", binding=BINDING, proof=PROOF)
    done = c.settle(exit, TARGET, state="complete", snapshot=FILE)

    async def record():
        for item in (op, send, answer, child, exit, done):
            await ledger.persist(item)
            assert ledger.record.operations[op.id] == item
            if item != op:
                with pytest.raises(EvidenceError):
                    await ledger.persist(op)
            if item == exit:
                with pytest.raises(EvidenceError, match="operation_conflict"):
                    await ledger.persist(exit.model_copy(update={"proof": "7" * 64}))

    asyncio.run(record())
    lab.restart()
    assert lab.manager.ledger.record.operations[op.id] == done
