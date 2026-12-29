"""The search for the hgraph release that broke us (.github/scripts/check_hgraph.py)."""

import sys
from pathlib import Path

import pytest

pytest.importorskip("packaging")
sys.path.append(str(Path(__file__).parents[2] / ".github" / "scripts"))

from check_hgraph import first_failure  # type: ignore[import-not-found]  # noqa: E402
from packaging.version import Version  # noqa: E402

RELEASES = [Version(v) for v in ("0.9.44", "0.9.45", "0.9.46", "0.9.47")]


@pytest.mark.parametrize(
    "bad,expected",
    [
        ([], (Version("0.9.47"), "", "")),
        (["0.9.46", "0.9.47"], (Version("0.9.45"), "0.9.46", "tests")),
        (["0.9.44"], (None, "0.9.44", "tests")),
    ],
)
def test_first_failure_names_the_release_to_blame(bad, expected):
    assert first_failure(RELEASES, lambda version: "tests" if str(version) in bad else "") == expected


def test_first_failure_stops_at_the_first_bad_release():
    tested = []

    def check(version):
        tested.append(str(version))
        return "tests" if str(version) == "0.9.45" else ""

    first_failure(RELEASES, check)
    assert tested == ["0.9.44", "0.9.45"]
