"""The monitor has its own strict envelope, independent of QueryDocument v1."""

import json
from pathlib import Path

import pytest

from takler.protocol import monitor_v1 as m
from takler.protocol.wire import WireError

ROOT = Path(__file__).parents[3]
VECTORS = json.loads(
    (ROOT / "tests/protocol/fixtures/monitor_v1_vectors.json").read_bytes()
)["cases"]


@pytest.mark.parametrize("case", VECTORS, ids=lambda case: case["id"])
def test_shared_monitor_document(case):
    raw = case["raw"].encode()
    if not case["valid"]:
        with pytest.raises(WireError):
            m.decode(raw, request=case["request"])
        return
    value = m.decode(raw, request=case["request"])
    assert m.decode(m.encode(value), request=case["request"]) == value
    with pytest.raises(WireError):
        m.decode(raw, request=not case["request"])


def test_selection_digest_and_schema():
    assert m.schema() == json.loads(
        (ROOT / "src/takler/protocol/monitor_v1_schema.json").read_bytes()
    )
    select = m.decode(VECTORS[1]["raw"].encode(), request=True).selection
    assert (
        select.digest()
        == m.decode(VECTORS[2]["raw"].encode(), request=True).selection_hash
    )
    for path in ("/", "/f/t", "/预报", "/" + "a" * 4095):
        assert (
            m.Selection(
                scope_path=path, depth=None, field_groups=["summary"]
            ).scope_path
            == path
        )
    for path in ("/" + "a" * 4096, "/f//t", "/f/.", "a", "/f/"):
        with pytest.raises(ValueError):
            m.Selection(scope_path=path, depth=None, field_groups=["summary"])


def test_monitor_size_limit_counts_bytes():
    raw = m.encode(m.Capabilities(version=1, op="capabilities"))
    for n in (-1, 0):
        assert (
            m.decode(raw.ljust(m.MAX_PAGE_BYTES + n), request=True).op == "capabilities"
        )
    with pytest.raises(WireError):
        m.decode(raw.ljust(m.MAX_PAGE_BYTES + 1), request=True)
    with pytest.raises(WireError):
        m.decode(b"\xff", request=True)
    valid = m.decode(
        next(c["raw"].encode() for c in VECTORS if c["id"] == "data"), request=False
    )
    with pytest.raises(WireError):
        m.encode(valid.model_copy(update={"payload": "x" * m.MAX_PAGE_BYTES}))
