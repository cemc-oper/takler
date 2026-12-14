"""A pinned contract used by both Python builders and the live binding."""

import json

from native.tools.reference.public_api import FIXTURE, contract, exercise
from takler.core import Bunch

EXPECTED = json.loads(FIXTURE.read_text())


def test_public_api_surface():
    assert contract() == {k: EXPECTED[k] for k in ("exports", "signatures")}


def test_objects_and_direct_assignments():
    assert exercise(Bunch()) == EXPECTED["example"]
