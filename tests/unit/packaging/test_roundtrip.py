"""Keep the installed page benchmark paired and independent of native imports."""

from collections import Counter
from pathlib import Path
import runpy

import pytest

TOOLS = Path(__file__).resolve().parents[3] / "native/tools/reference"
probe = runpy.run_path(str(TOOLS / "roundtrip.py"))


@pytest.mark.parametrize("phase", ["measure", "control"])
def test_rotate_all_cells_with_a_separate_warmup(phase):
    cells = probe["plan"](phase)
    assert [c["index"] for c in cells] == list(range(120))
    assert all(c["warmup"] == (c["trial"] == 0) for c in cells)
    assert sum(c["warmup"] for c in cells) == 24
    assert {c["trial"] for c in cells} == set(range(5))
    for extra in [0, 80]:
        for wire in ["grpc", "http"]:
            batch = [c for c in cells if c["extra"] == extra and c["transport"] == wire]
            assert Counter((c["server"], c["client"], c["side"]) for c in batch) == {
                key: 5
                for key in (
                    [
                        ("s5", name, side)
                        for name in ["python", "go", "standalone"]
                        for side in "ab"
                    ]
                    if phase == "control"
                    else [("s6", c, "") for c in probe["CLIENTS"]]
                    + [("s5", c, "") for c in ("go", "python")]
                )
            }
            assert (
                len({(c["server"], c["client"], c["side"]) for c in batch[6::6]}) == 4
            )


@pytest.mark.parametrize("client", ["python", "standalone", "combined"])
def test_require_published_pages_with_the_selected_binary(client):
    binary = {
        "combined": "takler_core_native",
        "standalone": "takler_summary_kernel",
    }.get(client)
    use = dict(
        source=client,
        python_pages=49 if not binary else 0,
        native_pages=49 if binary else 0,
        fallback_pages=0,
    )
    result = dict.fromkeys(probe["IDENTITY"], "identity")
    result.update(scope="/", nodes=100101, usage=use)
    record = dict(
        modules={f"{binary}.{binary}": "loaded.so"} if binary else {}, results=[result]
    )
    check = probe["publication"]
    assert check(record, client, 49) == ("identity",) * 7
    for other in {"python", "standalone", "combined"} - {client}:
        with pytest.raises(AssertionError):
            check(record, other, 49)
    with pytest.raises(AssertionError):
        check(record, client, 84)
    use["fallback_pages"] = 1
    with pytest.raises(AssertionError):
        check(record, client, 49)


def test_diagnostics_are_not_timing_samples():
    diag = probe["plan"]("diagnostic")
    assert len(diag) == 4 and all(
        c["phase"] == "diagnostic" and not c["warmup"] for c in diag
    )
    with pytest.raises(ValueError):
        probe["plan"]("mixed")
