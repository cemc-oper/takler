"""Load the actual module on demand. Only Python's import machinery caches it."""

from importlib import import_module
import sys

CORE = "takler_core_native"
STANDALONE = "takler_summary_kernel"


def load_core():
    return import_module(CORE)


def is_current(module):
    """Check a live owner's identity without importing or replacing a module."""
    return module is not None and module is sys.modules.get(CORE)
