"""Exercise independent contracts, including a Core that cannot be imported."""

import sys
from types import SimpleNamespace

import pytest
import takler_core_native as native

from takler._native import binding, query
from takler._native.capabilities import (
    supports_embedded,
    supports_service,
    supports_summary,
)


def test_embedded_server_has_an_independent_contract():
    assert supports_embedded(native)
    methods = {
        k: v for k, v in vars(native.EmbeddedServer).items() if not k.startswith("_")
    }
    methods.pop("rotate_token")
    missing_rotation = type("MissingRotation", (), methods)

    for field, bad in (
        ("EMBEDDED_API", True),
        ("EMBEDDED_API", 1),
        ("EMBEDDED_API", 2.0),
        ("EmbeddedServer", missing_rotation),
        ("EmbeddedServer", object),
    ):
        incomplete = SimpleNamespace(**vars(native))
        setattr(incomplete, field, bad)
        assert not supports_embedded(incomplete)
        assert supports_service(incomplete) and supports_summary(incomplete)


def test_real_module_uses_distinct_contracts(monkeypatch):
    assert supports_service(native) and supports_summary(native)
    monkeypatch.setitem(sys.modules, binding.STANDALONE, object())
    assert query.select_receiver() == ("combined", native.summary, None)
    for field in ("SERVICE_API", "LiveCore", "PublicVersion", "validate_recovery"):
        incomplete = SimpleNamespace(**vars(native))
        setattr(incomplete, field, None)
        assert not supports_service(incomplete)
        assert supports_summary(incomplete)


@pytest.mark.parametrize("version", [None, False, True, 1.0, "1", 2])
def test_same_top_level_version_does_not_enable_a_receiver(monkeypatch, version):
    old = SimpleNamespace(**vars(native))
    old.SUMMARY_API = version
    monkeypatch.setitem(sys.modules, binding.CORE, old)
    assert supports_service(old)
    assert query.select_receiver().source == "python"


@pytest.mark.parametrize("key", ["Kernel", "Fallback", "AssemblyError", "BudgetError"])
def test_incomplete_receiver(monkeypatch, key):
    api = SimpleNamespace(**vars(native.summary))
    setattr(api, key, object)
    old = SimpleNamespace(SUMMARY_API=1, summary=api)
    monkeypatch.setitem(sys.modules, binding.CORE, old)
    assert query.select_receiver().api is None


@pytest.mark.parametrize(
    "error",
    [
        ImportError("broken"),
        OSError("broken"),
        ModuleNotFoundError("broken", name="other"),
    ],
)
def test_discoverable_broken_core_never_loads_old_receiver(monkeypatch, error):
    def broken(name):
        assert name == binding.CORE
        raise error

    monkeypatch.setattr(binding, "import_module", broken)
    selected = query.select_receiver()
    assert selected.api is None
    assert "broken" in selected.reason


def test_only_absent_core_allows_standalone(monkeypatch):
    legacy = SimpleNamespace(**vars(native.summary), API_VERSION=1)

    def load(name):
        if name == binding.CORE:
            raise ModuleNotFoundError("absent", name=name)
        assert name == binding.STANDALONE
        return legacy

    monkeypatch.setattr(binding, "import_module", load)
    assert query.select_receiver().api is None  # Installed but failed to initialize.
    monkeypatch.setattr(query, "find_spec", lambda name: None)
    assert query.select_receiver() == ("standalone", legacy, None)
    legacy.API_VERSION = 2
    assert query.select_receiver().api is None


def test_checkpoint_does_not_depend_on_summary(monkeypatch):
    from takler._native.checkpoint import recovery_validator
    from takler.exceptions import CoreBindingError

    module = SimpleNamespace(SERVICE_API=10, validate_recovery=native.validate_recovery)
    monkeypatch.setitem(sys.modules, binding.CORE, module)
    assert recovery_validator() is native.validate_recovery
    assert not supports_summary(module)
    module.SERVICE_API = 9
    with pytest.raises(CoreBindingError, match="recovery API"):
        recovery_validator()


def test_replaced_module_cannot_publish_a_recovered_tree(monkeypatch, tmp_path):
    from takler.server import TaklerServer
    from takler.server.checkpoint import CheckpointRestoreError

    server = TaklerServer(checkpoint_file=tmp_path / "state")
    tree = server.bunch._native_tree
    assert tree.native is native and binding.is_current(native)
    monkeypatch.setitem(sys.modules, binding.CORE, SimpleNamespace(**vars(native)))
    assert not binding.is_current(tree.native)
    with pytest.raises(CheckpointRestoreError, match="binding changed"):
        server.checkpoint_manager._restore_into_bunch({})
    assert not server.bunch.flows
