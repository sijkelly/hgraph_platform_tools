"""hgraph releases on PyPI. Needs the ``packaging`` package."""

import json
import urllib.request

from packaging.version import Version


def available_releases() -> list[Version]:
    """Every hgraph release, oldest first, without pre-releases and yanked releases."""
    with urllib.request.urlopen("https://pypi.org/pypi/hgraph/json", timeout=30) as response:
        releases = json.load(response)["releases"]
    available = [Version(v) for v, files in releases.items() if any(not f["yanked"] for f in files)]
    return sorted(v for v in available if not v.is_prerelease)
