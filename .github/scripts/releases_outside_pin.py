"""Report hgraph releases on PyPI that are newer than the pin in pyproject.toml allows.

Prints GITHUB_OUTPUT lines: ``pin``, ``count``, ``newest`` and its ``series``, such as 0.10 (both empty when
count is 0).  Pre-releases and yanked releases are ignored.  Needs the ``packaging`` package.
"""

import tomllib
from pathlib import Path

from hgraph_releases import available_releases
from packaging.requirements import Requirement

project = tomllib.loads(Path("pyproject.toml").read_text())["project"]
pin = next(r.specifier for r in map(Requirement, project["dependencies"]) if r.name == "hgraph")

available = available_releases()
newest_allowed = max(v for v in available if v in pin)
outside = [v for v in available if v > newest_allowed]

print(f"pin={pin}")
print(f"count={len(outside)}")
print(f"newest={outside[-1] if outside else ''}")
print(f"series={f'{outside[-1].major}.{outside[-1].minor}' if outside else ''}")
