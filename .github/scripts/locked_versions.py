"""Print the hgraph versions pinned in uv.lock as GITHUB_OUTPUT lines.

hgraph-web is a compiled extension of hgraph, so the two are upgraded together.
hg-oap is not pinned here: pyproject.toml installs it from the sibling ../hg_oap checkout,
and the hg_oap fork check workflow tracks it instead.
"""

import tomllib
from pathlib import Path

lock = tomllib.loads(Path("uv.lock").read_text())
packages = {p["name"]: p for p in lock["package"]}

print(f"hgraph={packages['hgraph']['version']}")
print(f"hgraph_web={packages['hgraph-web']['version']}")
