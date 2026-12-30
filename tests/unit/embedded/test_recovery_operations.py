"""Operator receipts during recovery are scoped to one durable attempt."""

import hashlib
import json

import pytest

import takler as tk


@pytest.fixture
def parked(tmp_path):
    journal = tmp_path / "owner"
    journal.mkdir(mode=0o700)
    template = tk.Shell(
        type_id="test.park",
        script="""#!/bin/sh
exec "$TAKLER_PYTHON" - <<'PY'
import json, os
with open('accepted', 'x') as f:
    json.dump({k:v for k,v in os.environ.items() if k.startswith('TAKLER_')}, f)
PY
""",
        job_cmd='"$TAKLER_JOB" && exit 42',
    )
    flow = tk.Flow("work").limit("slot", 1)
    flow.shell("send", template).needs("slot")
    with tk.Server(journal=journal, workers=0) as old:
        run = old.begin(old.load(flow))
        assert run.wait(10).state == "uncertain"
        old.halt()
        old.park()
    (receipt,) = (journal / "jobs").glob("*/accepted")
    original = receipt.read_bytes()
    env = json.loads(original)

    def reopen():
        return tk.Server(
            journal=journal, workers=0, listen=env["TAKLER_ADDRESS"], recover=True
        )

    yield reopen, template, env, run.handle
    assert list((journal / "jobs").glob("*/accepted")) == [receipt]
    assert receipt.read_bytes() == original


def test_recovery_is_local_and_each_page_has_the_same_manifest(parked):
    reopen, template, env, _ = parked
    with reopen() as s:
        api = s.recovery
        info = api.capabilities()
        assert info["durable"] and info["recovering"]
        assert info["resolve"] and info["confirm"] and info["cancel"]
        page = api.inspect(limit=1)
        assert (
            page["total"] == 2
            and page["pending"] == page["missing"] == page["next"] == 1
        )
        assert env["TAKLER_JOB_PASSWORD"] not in json.dumps(page)
        later = api.inspect(start=1, limit=1, manifest=page["manifest"])
        assert later["items"] == [
            {"kind": "missing", "implementation": "test.park@1", "channel": "shell"}
        ]
        assert later["next"] is None
        for args in ({"limit": 65}, {"limit": 0}, {"start": 1}):
            with pytest.raises(RuntimeError):
                api.inspect(**args)
        with s.connect() as remote:
            for op, fields in [
                ("recovery_capabilities", {}),
                ("recovery_inspect", {"start": 0, "limit": 1}),
                ("recovery_operation", {"operation": "check"}),
                ("recovery_delivered", {"operation": "check"}),
                (
                    "recovery_apply",
                    {
                        "change": {
                            "operation": "check",
                            "manifest": page["manifest"],
                            "decision": {"kind": "confirm"},
                        }
                    },
                ),
            ]:
                with pytest.raises(RuntimeError, match="local owner"):
                    remote._command(op, **fields)
        s.register(template)
        with pytest.raises(RuntimeError, match="stale"):
            api.inspect(start=1, manifest=page["manifest"])
        item = api.inspect()["items"][0]
        tk.child(environment=env).init("received")
        with pytest.raises(RuntimeError, match="stale"):
            api.resolve(item, operation="check", evidence="somewhere", result=0)
        assert api.operation("check") is None
        assert api.inspect()["items"][0]["target"]["task_id"] == "received"
        tk.child(environment=env).complete(10)
        assert s.inspect("/work")["limits"]["slot"] == 0


@pytest.mark.parametrize("failure", ["reply", "adapter", "none"])
def test_cancel_has_one_offer_and_the_original_job_can_finish(
    parked, monkeypatch, failure
):
    reopen, template, env, handle = parked
    offered = []
    options = dict(operation="stop-1", reason="site review")

    def request(receipt):
        assert receipt["target"]["attempt_id"] == env["TAKLER_ATTEMPT_ID"]
        assert env["TAKLER_JOB_PASSWORD"] not in json.dumps(receipt)
        assert api.operation("stop-1")["delivery"] == "unknown"
        offered.append(receipt["operation"])
        if failure == "adapter":
            raise TimeoutError("adapter")

    def lose_reply(op, **fields):
        result = command(op, **fields)
        if op == "recovery_apply":
            raise TimeoutError("reply")
        return result

    with reopen() as s:
        s.register(template)
        api = s.recovery
        item = api.inspect()["items"][0]
        command = s._command
        if failure == "none":
            api.cancel(item, send=request, **options)
        else:
            with (
                monkeypatch.context() as mp,
                pytest.raises(TimeoutError, match=failure),
            ):
                if failure == "reply":
                    mp.setattr(s, "_command", lose_reply)
                api.cancel(item, send=request, **options)
        c = api.operation("stop-1")
        assert c["delivery"] == ("returned" if failure == "none" else "unknown")
        assert c["completed"] is None and not c["verified"]
        assert api.cancel(item, send=request, **options) == c
        active = api.inspect()["items"][0]
        assert active["cancel_operation"] == "stop-1"
        with pytest.raises(RuntimeError, match="already requested"):
            api.cancel(active, operation="another", reason="site review", send=request)
        assert s.inspect("/work")["limits"]["slot"] == 1
        s.checkpoint()
        s.park()
    with reopen() as again:
        again.register(template)
        api = again.recovery
        assert api.cancel(item, send=request, **options) == c
        assert offered == ([] if failure == "reply" else ["stop-1"])
        tk.child(environment=env).complete("finished despite cancellation")
        status = api.operation("stop-1")
        assert status["verified"] and status["completed"]
        assert again.inspect("/work")["limits"]["slot"] == 0
        again.finish_recovery()
        assert again.attach(handle).result().outputs == {
            "/work/send": "finished despite cancellation"
        }


def test_resolve_lost_reply_and_second_interruption_after_confirmation(
    parked, monkeypatch
):
    reopen, template, env, handle = parked
    with reopen() as s:
        s.register(template)
        api = s.recovery
        item = api.inspect()["items"][0]

        async def unsupported(_):
            raise AssertionError

        with pytest.raises(TypeError):
            api.cancel(item, operation="cancel", reason="local", send=unsupported)
        assert api.operation("cancel") is None
        api.cancel(item, operation="cancel", reason="requested")
        item = api.inspect()["items"][0]
        command = s._command

        def lose_reply(op, **fields):
            command(op, **fields)
            raise TimeoutError("lost")

        options = dict(operation="resolve", abort="stopped", evidence="private-receipt")
        with pytest.raises(ValueError):
            api.resolve(item, result=45, **options)
        with monkeypatch.context() as mp, pytest.raises(TimeoutError):
            mp.setattr(s, "_command", lose_reply)
            api.resolve(item, **options)
        r = api.operation("resolve")
        assert not r["fresh"] and not r["completed"]
        assert "private-receipt" not in json.dumps(r)
        assert r["evidence_sha256"] == hashlib.sha256(b"private-receipt").hexdigest()
        assert api.resolve(item, **options) == r
        with pytest.raises(RuntimeError, match="conflict"):
            api.resolve(item, **{**options, "abort": "different"})
        c = api.operation("cancel")
        assert c["verified"] and not c["completed"]
        assert s.inspect("/work")["limits"]["slot"] == 0
        review = api.inspect()
        assert review["total"] == 0
        ack = api.confirm(review, operation="first")
        assert not ack["released"]
        assert api.inspect()["confirmation"] == "first"
        s.checkpoint()
    with reopen() as s:
        api = s.recovery
        assert api.operation("resolve") == r
        assert api.operation("first")["session"] != api.capabilities()["session"]
        with pytest.raises(RuntimeError, match="missing"):
            api.confirm(api.inspect(), operation="second")
        s.register(template)
        with pytest.raises(RuntimeError, match="wrong"):
            s.finish_recovery(confirmation="first")
        with pytest.raises(RuntimeError, match="stale"):
            api.confirm(review, operation="second")
        with pytest.raises(RuntimeError, match="denied"):
            tk.child(environment=env).complete("late")
        api.confirm(api.inspect(), operation="second")
        with pytest.raises(RuntimeError, match="recovery"):
            s.restart()
        assert s.finish_recovery(confirmation="second")["released"]
        assert api.operation("second")["released"]
        assert not s.status()["running"]
        s.restart()
        assert s.attach(handle).wait(3).state == "failed"


def test_memory_only_service_cannot_recover():
    with tk.Server() as s:
        capabilities = s.recovery.capabilities()
        for key in ("durable", "recovering", "resolve", "confirm", "cancel"):
            assert capabilities[key] is False
        with pytest.raises(RuntimeError, match="no recovery"):
            s.recovery.inspect()
