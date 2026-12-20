from pathlib import Path
import json
from runpy import run_path
from types import SimpleNamespace

import pytest

from takler.serialization.checkpoint import restore_checkpoint
from takler.serialization.registry import using_registry

corpus = SimpleNamespace(
    **run_path(
        str(Path(__file__).resolve().parents[3] / "scripts" / "checkpoint_corpus.py")
    )
)


@pytest.mark.parametrize("kind", corpus.KINDS)
def test_tree_selection_and_single_mutation_refusal(tmp_path, kind):
    folder = tmp_path / kind
    record = corpus.freeze(folder, kind, 8)
    path = folder / "source.check"
    assert record["sha256"] == corpus.digest(path)
    assert record["nodes"] == 12
    assert len(corpus.reject(folder, path, kind)) == (22 if kind == "T3" else 15)
    registry, task_type, calls = corpus.registry_for(kind)
    assert (corpus.TYPE_ID in registry._ids) == (kind != "T1")
    with using_registry(registry):
        data = path.read_bytes()
        tree = restore_checkpoint(data)
        corpus.check_tree(
            tree,
            kind,
            8,
            task_type,
            31,
            held=False,
            credentials=json.loads(data)["secrets"]["job_passwords"],
        )
        assert calls == ({"construct": 1, "restore_runtime": 1} if kind == "T3" else {})


@pytest.mark.parametrize("mutation", ["precision", "secret", "root", "calendar"])
def test_valid_field_changes_require_the_independent_oracle(tmp_path, mutation):
    folder = tmp_path / "source"
    record = corpus.freeze(folder, "T3", 8)
    path = folder / "source.check"
    data = json.loads(path.read_bytes())
    credentials = json.loads(path.read_bytes())["secrets"]["job_passwords"]
    runtime = data["runtime"]["nodes"]
    if mutation == "precision":
        runtime[corpus.STATION]["runtime_data"]["readings"]["readings"][0] = int(
            float(corpus.BIG)
        )
    elif mutation == "secret":
        data["secrets"]["job_passwords"][corpus.ACTIVE]["password"] = credentials[
            corpus.UNKNOWN
        ]["password"]
    elif mutation == "root":
        runtime["/"]["meter_values"]["progress"] = 3
    else:
        runtime["/suite"]["calendar"]["flow_time"] = corpus.CLOCK.replace(
            microsecond=12
        ).isoformat()
    path.write_text(json.dumps(data))
    assert record["sha256"] != corpus.digest(path)
    registry, task_type, _ = corpus.registry_for("T3")
    with using_registry(registry):
        tree = restore_checkpoint(data)
        with pytest.raises(AssertionError):
            corpus.check_tree(
                tree, "T3", 8, task_type, 31, held=False, credentials=credentials
            )
