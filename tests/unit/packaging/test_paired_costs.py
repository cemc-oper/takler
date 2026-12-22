from pathlib import Path
import runpy

import pytest


ROOT = Path(__file__).resolve().parents[3]
COST = runpy.run_path(str(ROOT / "native/tools/reference/paired_costs.py"))


def fixture(phase):
    layout = [*COST["query_layout"](phase), *COST["process_layout"](phase)]
    rows = []
    for scope, role, side in layout:
        for trial in range(5):
            data = dict(zip(COST["SCOPES"], scope, strict=True))
            rows.append(
                dict(
                    **data,
                    valid=True,
                    phase=phase,
                    role=role,
                    side=side,
                    sample=str(len(rows)),
                    warmup=not trial,
                    trial=trial,
                    wall_ns=100 + int(side == "a"),
                    cpu_ns=20,
                    rss_kib=40,
                    first_ns=50,
                    service_ns=60,
                    build_ns=25 if data["cache"] == "fresh" else None,
                )
            )
    return rows


def matched(phase):
    data = COST["table"](fixture(phase), phase)
    return list(COST["pairs"](data, phase))


def test_quartets_exclude_warmups_and_keep_roles_separate():
    baseline = matched("control")
    assert len(baseline) == 804
    bounds = COST["freeze"](baseline)
    assert len(bounds) == 201
    observed = matched("measure")
    assert len(observed) == 980
    for row in observed:
        assert row["trial"] in (1, 2, 3, 4)
        if row["case"] == "P01":
            assert row["baseline"] in ("s6-python", "s6-standalone")
            assert row["candidate"] == "s6-combined"
        if row["case"] == "P02":
            assert row["baseline"].replace("s5-", "s6-") == row["candidate"]
    result = COST["summarize"](observed, bounds)
    assert len(result) == 245
    assert {r["decision"] for r in result} == {"unconfirmed"}


@pytest.mark.parametrize(
    "values,decision",
    [
        ([3, 2, 5, -1], "lower"),
        ([-4, -3, 1, -3], "higher"),
        ([-1, -1, 10, 10], "unconfirmed"),
        ([1, 1, 1, 1], "unconfirmed"),
        ([-1, -1, -1, -1], "unconfirmed"),
    ],
)
def test_require_an_effect_beyond_the_bound_and_consistent_direction(values, decision):
    group = [r for r in matched("measure") if r["metric"] == "wall_ns"][:4]
    for row, value in zip(group, values, strict=True):
        row.update(after=row["before"] - value, saving=value)
    summary = COST["summarize"](group, {COST["reference"](group[0]): 1})
    assert summary[0]["decision"] == decision


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "duplicate",
        "reused",
        "warmup",
        "phase",
        "invalid",
        "metric",
        "capture",
    ],
)
def test_reject_incomplete_or_mixed_observations(fault):
    cells = fixture("measure")
    if fault == "missing":
        cells.pop()
    elif fault == "duplicate":
        cells.append(cells[0])
    elif fault == "reused":
        cells[1]["sample"] = cells[0]["sample"]
    elif fault == "warmup":
        cells[0]["warmup"] = False
    elif fault == "phase":
        cells[-1]["phase"] = "control"
    elif fault == "invalid":
        cells[1]["valid"] = False
    elif fault == "metric":
        cells[1]["cpu_ns"] = 0
    else:
        cells[1]["build_ns"] = None
    with pytest.raises(ValueError):
        COST["table"](cells, "measure")
