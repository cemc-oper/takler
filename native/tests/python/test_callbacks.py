import pytest

from native.tests.python.test_binding import Host
from native.tests.python.test_node_api import document
from takler.core import Bunch


def waiting():
    root = Bunch()
    flow = root.add_flow("f")
    flow.add_limit("work", 1)
    flow.add_task("a").add_in_limit("work")
    data = document(root)
    host = Host(data)
    host("begin")
    return host, submit(host), data["root"]["flows"][0]


def submit(host):
    actions = host.tickets()
    ticket = next(actions)
    host("authorize", ticket=ticket)
    host("settle", ticket=ticket, outcome="submitted")
    assert list(actions) == []
    assert host("can_start", ticket=ticket)
    return ticket


@pytest.mark.parametrize("replace", [False, True])
def test_delayed_after_requeue_or_replace(replace):
    host, old, spec = waiting()
    host("requeue", path="/f" if replace else old["path"])
    if replace:
        host("replace", path="/f", flow=spec)
    new = submit(host)
    assert new["attempt"] != old["attempt"]
    assert (new["generation"] != old["generation"]) == replace
    before = host("inspect")
    assert not host("can_start", ticket=old)
    for uncertain in [False, True]:
        assert not host("failure", ticket=old, uncertain=uncertain, reason="late")
    assert before == host("inspect") and host("can_start", ticket=new)


def test_skipped_start_releases_slots_even_when_halted():
    host, ticket, _ = waiting()
    host("halt", value=True)
    assert not host("can_start", ticket=ticket)
    assert host("failure", ticket=ticket, uncertain=False, reason="skipped")
    assert host("inspect", path=ticket["path"])["status"] == "aborted"
    assert host("usage", path="/f", name="work") == [0, []]


def test_external_timeout_keeps_holder_until_proof():
    host, ticket, _ = waiting()
    path = ticket["path"]
    assert host("failure", ticket=ticket, uncertain=True, reason="timeout")
    assert not host("can_start", ticket=ticket)
    assert host("inspect", path=path)["execution"]["unknown"] == "timeout"
    assert host("usage", path="/f", name="work") == [1, [path]]
    with pytest.raises(RuntimeError):
        host("requeue", path=path)
    for op in (dict(op="init", task_id="job"), dict(op="complete")):
        host("report", path=path, attempt=ticket["attempt"], report=op)
        assert not host("failure", ticket=ticket, uncertain=True, reason="late")
        assert host("inspect", path=path)["execution"]["unknown"] is None
    assert host("usage", path="/f", name="work") == [0, []]
