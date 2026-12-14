import pytest
from native.tools.reference.shadow import compare, capture, frozen_cases, Incomplete
from takler.core import Task


def test_frozen_python_trace():
    assert sum(map(compare, frozen_cases())) == 80


def test_shadow_cannot_execute_and_does_not_guess(monkeypatch):
    monkeypatch.setenv("TAKLER_CORE_BACKEND", "python")
    cases = capture()

    def forbidden(*args, **kwargs):
        raise AssertionError("executed a task in shadow")

    monkeypatch.setattr(Task, "run", forbidden)
    assert sum(map(compare, cases)) == 80
    case = cases[0]
    cmd = case["steps"][1]["command"]
    for field in ("clock", "slices"):
        saved = cmd.pop(field)
        with pytest.raises(Incomplete, match=field):
            compare(case)
        cmd[field] = saved
    part = cmd["slices"][0]
    saved = part.pop("outcomes")
    with pytest.raises(Incomplete, match="execution outcomes"):
        compare(case)
    part["outcomes"] = saved
    with pytest.raises(AssertionError, match="submission differs at slice 0"):
        part["outcomes"] = [["/wrong", "submitted"]]
        compare(case)
    part["outcomes"] = saved
    case["steps"][4]["expect"]["used"] = 99
    with pytest.raises(AssertionError, match="step 5 differs in used"):
        compare(case)
