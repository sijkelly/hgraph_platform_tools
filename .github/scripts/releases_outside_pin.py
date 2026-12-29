"""Report hgraph releases on PyPI that are newer than the pin in pyproject.toml allows.

Prints GITHUB_OUTPUT lines: ``pin``, ``count`` and ``newest`` (empty when count is 0).
Pre-releases and yanked releases are ignored.  Needs the ``packaging`` package.
"""

import json
import tomllib
import urllib.request
from pathlib import Path

from packaging.requirements import Requirement
from packaging.version import Version

project = tomllib.loads(Path("pyproject.toml").read_text())["project"]
pin = next(r.specifier for r in map(Requirement, project["dependencies"]) if r.name == "hgraph")

with urllib.request.urlopen("https://pypi.org/pypi/hgraph/json", timeout=30) as response:
    releases = json.load(response)["releases"]

available = [Version(v) for v, files in releases.items() if any(not f["yanked"] for f in files)]
available = sorted(v for v in available if not v.is_prerelease)
newest_allowed = max(v for v in available if v in pin)
outside = [v for v in available if v > newest_allowed]

print(f"pin={pin}")
print(f"count={len(outside)}")
print(f"newest={outside[-1] if outside else ''}")
