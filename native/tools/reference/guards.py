"""Check the guard table in takler-core/tests/guards.rs on the pinned engine."""

import datetime
from takler.core import Bunch, NodeStatus

for mask in range(256):
    paused, seen, ft, end, fe, go, fg, abort = (bool(mask & (1 << n)) for n in range(8))
    f = Bunch().add_flow("f")
    f.add_event("finish", end)
    f.add_event("go", go)
    f.add_limit("slots", 1)
    t = f.add_task("t")
    t.add_in_limit("slots")
    t.add_time("09:30")
    t.add_time("10:30")
    t.add_complete_trigger("/f:finish == set")
    t.add_trigger("/f:go == set")
    f.begin()
    f.calendar.flow_time = datetime.datetime(2026, 12, 12, 10, 30 if seen else 31)
    f.calendar_changed(f.calendar)
    if paused:
        t.suspend()
    if ft:
        t.free_dependencies("time")
    if fg:
        t.free_dependencies("trigger")
    if fe:
        t.complete_trigger_expression.set_free()
    if abort:
        t.set_node_status_only(NodeStatus.aborted)
    ready = not paused and (seen or ft)
    done = ready and (end or fe)
    submit = ready and not done and not abort and (go or fg)
    assert t.check_dependencies() == submit, mask
    assert t.is_complete_triggered == done, mask
print("Python 256 guard combinations matched")
