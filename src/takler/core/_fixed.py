"""Resolve descriptor reads against the writer's current projection, if any."""

from contextlib import contextmanager
from contextvars import ContextVar


_source = ContextVar("takler_private_snapshot", default=None)


def reader(core):
    active = _source.get()
    if active and active[0] is core:
        return active[1]
    return core


@contextmanager
def fixed_fields(tree):
    if tree is None:
        yield
        return
    core = tree.flush()
    active = [core, core.pin()]
    token = _source.set(active)
    try:
        yield
    finally:
        # An extension may have scheduled a callback with a copied context.
        # Do not retain private state or redirect later live reads in that task.
        active.clear()
        _source.reset(token)
