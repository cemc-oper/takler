import json
from io import StringIO
from pathlib import Path
from runpy import run_path

import pytest

from takler.core import Bunch
from takler.server.scheduler import Scheduler


probe = run_path(
    str(Path(__file__).resolve().parents[3] / "scripts" / "checkpoint_reuse.py")
)
inspect = probe["inspect"]
runtime_rows = probe["runtime_rows"]


def stream(rows):
    data = ",".join(f'"/{i}":{item}' for i, item in enumerate(rows))
    return (
        '{"format_version":3,"saved_at":"test","definition":{},"runtime":'
        '{"server_state":{},"nodes":{' + data + '}},"secrets":{"job_passwords":{}}}'
    )


def test_exact_private_rows_are_preserved():
    bunch = Bunch()
    flow = bunch.add_flow("f")
    for i in range(20):
        flow.add_task(f"t{i}")
    flow.begin()
    scheduler = Scheduler(bunch)
    try:
        version = scheduler.version_store.pin()
        text = StringIO()
        version.checkpoint_stream(text.write)
        raw = text.getvalue()
        assert list(runtime_rows(raw)) == [row.runtime for row in version.iter_nodes()]
        measurements = inspect(raw)
        assert measurements["records"] == 22 and measurements["hits_16"] == 19
        assert "/f/" not in json.dumps(measurements)
    finally:
        scheduler.query_service.close()


def test_only_byte_identical_rows_within_the_limit_are_counted():
    encoded = '{"field":"é"}'
    escaped = r'{"field":"\u00e9"}'
    large = json.dumps({"field": "X" * 4097})
    assert json.loads(encoded) == json.loads(escaped)
    data = stream([encoded, escaped, encoded, large, large])
    report = inspect(data)
    assert report["hits_16"] == 1 and report["excluded"] == 2
    assert inspect(stream([encoded]))["hits_16"] == 0
    rows = [json.dumps({"i": n}) for n in range(17)]
    report = inspect(stream(rows + [rows[0]]))
    assert report["hits_16"] == 0 and report["hits_128"] == 1


@pytest.mark.parametrize(
    "document", ["{}", stream([]), stream(["null"]), stream(["{}"])[:-5]]
)
def test_nonstream_input_cannot_be_assigned_a_hit_rate(document):
    with pytest.raises(ValueError):
        inspect(document)
