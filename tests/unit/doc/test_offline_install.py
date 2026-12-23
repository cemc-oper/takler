"""The offline guide must leave existing installations and media intact."""

from pathlib import Path
import shutil
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[3]
EXAMPLE = ROOT / "doc/examples/installation/install_offline.sh"
pytestmark = pytest.mark.skipif(
    not sys.platform.startswith("linux") or not shutil.which("bash"),
    reason="Linux offline wheel guide",
)


@pytest.mark.parametrize(
    "scenario,diagnostic",
    [
        ("existing", "new environment"),
        ("dangling", "new environment"),
        ("inside", "outside the installation media"),
        ("alias", "outside the installation media"),
        ("role", "Unknown installation role"),
        ("unverified", "Untrusted media index"),
    ],
)
def test_reject_before_creating_environment(tmp_path, scenario, diagnostic):
    media = tmp_path / "untrusted media"
    media.mkdir()
    destination = tmp_path / "new environment"
    if scenario == "existing":
        destination.mkdir()
        (destination / "keep").write_text("original")
    elif scenario == "dangling":
        destination.symlink_to(tmp_path / "absent")
    elif scenario == "inside":
        destination = media / "new"
    elif scenario == "alias":
        alias = tmp_path / "indirect"
        alias.symlink_to(media, target_is_directory=True)
        destination = alias / "new"

    result = subprocess.run(
        [
            "bash",
            EXAMPLE,
            media,
            sys.executable,
            destination,
            "unknown" if scenario == "role" else "client",
        ],
        cwd=ROOT,
        text=True,
        capture_output=True,
        timeout=15,
    )
    assert result.returncode == 2, result
    assert diagnostic in result.stderr
    assert not list(media.iterdir())
    if scenario == "existing":
        assert (destination / "keep").read_text() == "original"
    else:
        assert not destination.exists()
        assert destination.is_symlink() == (scenario == "dangling")
