"""Resolve only the recovery contract requested by a native checkpoint view."""

from takler.exceptions import CoreBindingError

from .binding import load_core
from .capabilities import supports_recovery


def recovery_validator():
    native = load_core()
    if not supports_recovery(native):
        raise CoreBindingError("Incompatible takler-core-native recovery API")
    return native.validate_recovery
