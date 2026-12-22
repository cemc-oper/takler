"""Choose exactly one receiver interface for a summary read."""

from importlib.util import find_spec
from typing import NamedTuple

from . import binding
from .capabilities import supports_summary


class Selection(NamedTuple):
    source: str
    api: object | None
    reason: str | None = None


def select_receiver() -> Selection:
    """Retain legacy acceleration only on clients with no discoverable Core."""
    try:
        try:
            module = binding.load_core()
        except ModuleNotFoundError as exc:
            if exc.name != binding.CORE or find_spec(binding.CORE) is not None:
                raise
            module = binding.import_module(binding.STANDALONE)
            if supports_summary(module, standalone=True):
                return Selection("standalone", module)
            return Selection("python", None, "incompatible standalone receiver")

        if supports_summary(module):
            return Selection("combined", module.summary)
        return Selection("python", None, "incompatible Core receiver")
    except (ImportError, OSError) as exc:
        return Selection("python", None, f"{type(exc).__name__}: {exc}")
