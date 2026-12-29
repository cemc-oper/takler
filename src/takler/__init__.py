"""Takler's public scripting API, loaded on demand."""

__all__ = [
    "Flow",
    "Handle",
    "Node",
    "ResultRejected",
    "Run",
    "RunError",
    "RunResult",
    "Server",
    "Shell",
    "Snapshot",
    "Task",
    "TaskCancelled",
    "TaskContext",
    "TaskRef",
    "WaitTimeout",
    "child",
    "connect",
    "read_snapshot",
    "run",
    "run_async",
    "task",
]


def __getattr__(name):
    if name in __all__:
        from . import embedded

        value = getattr(embedded, name)
        globals()[name] = value
        return value
    if name == "__version__":
        from importlib.metadata import PackageNotFoundError, version

        try:
            value = version("takler")
        except PackageNotFoundError:
            pass
        else:
            globals()[name] = value
            return value
    raise AttributeError(name)
