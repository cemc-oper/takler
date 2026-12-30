"""Delegation fixes parameter visibility, scope and the whole version."""

import hashlib
import json
import time

import pytest

import takler as tk


@pytest.mark.parametrize("remote", [False, True])
def test_detail_matches_a_summary_through_mutations_and_partial_reconnect(remote):
    with tk.Server(listen="127.0.0.1:0") as s, s.connect() as client:
        api = client if remote else s
        public = "重庆🛰" * 18000
        left = (
            tk.Flow("maps")
            .parameter("CITY", public)
            .parameter("HIDDEN", "private-value")
        )
        need = left.noop("ready").event("gate").meter("percent")
        right = tk.Flow("maps2")
        dependent = right.noop("peer", after=need)
        a, b = api.load_many([left, right])
        with api.snapshot(a, parameters=["CITY"]) as view, api.snapshot(b) as other:
            reader = tk.read_snapshot(s.address, token=view.token)
            first = reader.detail_chunk(need, limit=65535)
            assert (
                first["next"] == len(first["data"].encode())
                and first["total_bytes"] > 65536
            )
            reader.close()
            api.event(need, "gate", expected=a)
            api.meter(need, "percent", 54, expected=a)
            api.set_parameter(left, "CITY", "now", expected=a)
            with tk.read_snapshot(s.address, token=view.token) as reader:
                total = first["data"]
                chunk = first
                while chunk["next"] is not None:
                    chunk = reader.detail_chunk(need, start=chunk["next"])
                    assert chunk["stamp"] == first["stamp"] == view.stamp
                    assert chunk["sha256"] == first["sha256"]
                    total += chunk["data"]
                assert len(total.encode()) == first["total_bytes"]
                assert hashlib.sha256(total.encode()).hexdigest() == first["sha256"]
                assert "private-value" not in total and s.token not in total
                detail = reader.detail(need)
                assert json.loads(total) == detail == view.detail(need)
                assert detail["parameters"][1] == {
                    "path": "/maps",
                    "user": [
                        {"name": "CITY", "value": public, "redacted": False},
                        {"name": "HIDDEN", "redacted": True},
                    ],
                }
                assert detail["runtime"]["events"] == {"gate": False}
                assert detail["runtime"]["meters"] == {"percent": 0}
                summary = list(reader)[1]
                for key in ["state", "suspended", "try_no", "observation"]:
                    assert summary[key] == detail["runtime"][key]
                assert api.status()["snapshots"]["detail_bytes"] >= first["total_bytes"]
                for path in (
                    "/maps2/peer",
                    "/maps/../maps2/peer",
                    "/maps/missing",
                    "/",
                ):
                    with pytest.raises(RuntimeError, match="denied"):
                        reader.detail(path)
                with pytest.raises(RuntimeError, match="denied"):
                    reader.detail_chunk(need, start=first["total_bytes"])
            assert "/maps/" not in str(other.detail(dependent))
            with api.snapshot() as new:
                assert new.stamp["revision"] > view.stamp["revision"]
                current = new.detail(need)
                assert current["runtime"]["events"] == {"gate": True}
                assert current["runtime"]["meters"] == {"percent": 54}
                assert "value" not in current["parameters"][1]["user"][0]
                assert "/maps/ready" in new.detail(dependent)["definition"]["trigger"]
        assert api.status()["snapshots"]["detail_bytes"] == 0


def test_selection_bounds_expiry_and_individual_secret_fields():
    @tk.task
    def hidden(ctx, private):
        return private

    with tk.Server(listen="127.0.0.1:0") as s:
        f = tk.Flow("jobs")
        node = f.task("t", hidden, private="task-input")
        run = s.begin(s.load(f))
        run.wait(4).raise_for_status()
        for invalid in (["TAKLER_JOB_PASSWORD"], ["p"] * 257, [""], ["x" * 257]):
            with pytest.raises(ValueError):
                s.snapshot(parameters=invalid)
        with pytest.raises(TypeError):
            s.snapshot(parameters="P")
        with s.snapshot(run.handle, ttl=0.15) as view:
            item = view.detail(node)
            assert "task-input" not in str(item)
            assert item["runtime"]["attempt_id"]
            for start, limit in [(0, 3), (-1, 20), (0, 65537), (True, 12)]:
                with pytest.raises(ValueError):
                    view.detail_chunk(node, start=start, limit=limit)
            reader = tk.read_snapshot(s.address, token=view.token)
            time.sleep(0.2)
            with pytest.raises(RuntimeError, match="denied"):
                reader.detail(node)
            with pytest.raises(RuntimeError, match="unavailable"):
                view.detail(node)


def test_oversized_selected_detail_leaves_other_reads_available():
    with tk.Server() as s:
        f = tk.Flow("data").parameter("HUGE", "a" * (16 * 1024**2))
        f.noop("t")
        handle = s.load(f)
        with s.snapshot(handle, parameters=["HUGE"]) as view:
            with pytest.raises(RuntimeError, match="16 MiB"):
                view.detail("/data/t")
            assert len(list(view)) == 2
        with s.snapshot(handle) as view:
            assert view.detail("/data/t")["parameters"][1]["user"][0]["redacted"]


def test_a_reader_never_assembles_inconsistent_detail_parts():
    content = '{"path":"/ok"}'
    one = dict(
        path="/ok",
        stamp={},
        total_bytes=len(content),
        sha256=hashlib.sha256(content.encode()).hexdigest(),
        data=content,
        start=0,
        next=None,
    )
    for bad in [
        dict(next=0),
        dict(total_bytes=4096),
        dict(path="/no"),
        dict(stamp={"revision": 1}),
        dict(data=""),
        dict(sha256="0" * 64),
    ]:
        with tk.Snapshot(
            "opaque", {}, lambda *_: None, detail=lambda *_: one | bad
        ) as v:
            with pytest.raises(RuntimeError):
                v.detail("/ok")
    p = one | dict(data=content[:5], next=5)
    q = one | dict(start=5, data=content[5:], sha256="b" * 64)
    with tk.Snapshot(
        "opaque",
        {},
        lambda *_: None,
        detail=lambda _, p0, start, limit: p if not start else q,
    ) as v:
        with pytest.raises(RuntimeError, match="identity"):
            v.detail("/ok")
