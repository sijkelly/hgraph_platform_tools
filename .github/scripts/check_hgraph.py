"""Test this repo and ../hg_oap against an hgraph release, and name the release that broke them.

``check_hgraph.py newest`` upgrades uv.lock to the newest release the pin allows and tests it, even when it is the
release already locked: this repo and hg_oap change too.  If that fails, it tests the locked release and then each
later one, oldest first, until one fails.  On success uv.lock is left upgraded.

``check_hgraph.py only VERSION`` tests that release alone.

Prints GITHUB_OUTPUT lines and sends everything else to stderr:

- ``result``: ``pass``; ``broken`` (a release broke the checks) or ``ours`` (they fail on the locked release too)
- ``locked`` and ``newest``: the versions in uv.lock before and after the upgrade
- ``breaking`` and ``last_good``: the release that failed first and the one tested before it, when there are any
- ``failed``: the name of the check that failed

The failing check's output is left in ``check.log``.  Needs the ``packaging`` package.
"""

import subprocess
import sys
import tomllib
from collections.abc import Callable, Iterable
from pathlib import Path

from hgraph_releases import available_releases
from packaging.version import Version

HG_OAP = Path("../hg_oap")
LOG = Path("check.log")
# A release can also hang a test
TIMEOUT_SECONDS = 15 * 60


def locked_version() -> Version:
    """The hgraph version in uv.lock."""
    packages = tomllib.loads(Path("uv.lock").read_text())["package"]
    return next(Version(p["version"]) for p in packages if p["name"] == "hgraph")


def run(command: str, cwd: Path = Path(".")) -> bool:
    """Run a command, keeping its output in LOG, and say whether it succeeded."""
    print(f"$ {command}  (in {cwd})", file=sys.stderr, flush=True)
    with LOG.open("w") as log:
        try:
            code = subprocess.run(
                command.split(), cwd=cwd, stdout=log, stderr=subprocess.STDOUT, timeout=TIMEOUT_SECONDS
            ).returncode
        except subprocess.TimeoutExpired:
            log.write(f"\nStopped after {TIMEOUT_SECONDS} seconds\n")
            code = 1
    print("\n".join(LOG.read_text(errors="replace").splitlines()[-5:]), file=sys.stderr, flush=True)
    return code == 0


def failed_check(version: Version) -> str:
    """Install a release and run every check on it; the name of the first that fails, or an empty string."""
    # These packages are compiled against each other, so they share a version
    oap_packages = f"hgraph[web]=={version} hgraph-web=={version} hgraph-persistence=={version}"
    checks: list[tuple[str, str, Path]] = [
        (
            "installing it",
            f"uv lock --upgrade-package hgraph=={version} --upgrade-package hgraph-web=={version}",
            Path("."),
        ),
        ("installing it", "uv sync --frozen --extra dev", Path(".")),
        ("the platform tests", ".venv/bin/python -m pytest tests/ -q -ra", Path(".")),
        ("the type check", ".venv/bin/python -m mypy .", Path(".")),
        ("installing it for hg_oap", "uv sync --frozen --python 3.12 --all-extras --all-groups", HG_OAP),
        ("installing it for hg_oap", f"uv pip install --python .venv/bin/python {oap_packages}", HG_OAP),
        ("the hg_oap tests", ".venv/bin/python -m pytest -q -ra -p no:cacheprovider -n 4", HG_OAP),
    ]
    return next((name for name, command, cwd in checks if not run(command, cwd)), "")


def first_failure(versions: Iterable[Version], check: Callable[[Version], str]) -> tuple[Version | None, str, str]:
    """The last release that passed before the first failure, the release that failed, and the failed check.

    Releases are tested in the order given.  The last two are empty when every release passes.
    """
    last_good = None
    for version in versions:
        failed = check(version)
        if failed:
            return last_good, str(version), failed
        last_good = version
    return last_good, "", ""


def check_newest() -> dict[str, object]:
    """Test the newest release the pin allows and, if it fails, find the release to blame."""
    locked = locked_version()
    subprocess.run(
        "uv lock --upgrade-package hgraph --upgrade-package hgraph-web".split(), check=True, stdout=sys.stderr
    )
    newest = locked_version()
    outputs: dict[str, object] = {"locked": locked, "newest": newest}
    if not failed_check(newest):
        return outputs | {"result": "pass"}

    print("Failed. Testing every release from the locked one on.", file=sys.stderr)
    releases = [v for v in available_releases() if locked < v <= newest]
    last_good, breaking, failed = first_failure([locked, *releases], failed_check)
    if not breaking:
        print("::warning::The checks failed once and then passed on the same release", file=sys.stderr)
        return outputs | {"result": "pass"}
    if last_good is None:
        return outputs | {"result": "ours", "failed": failed}
    return outputs | {"result": "broken", "breaking": breaking, "last_good": last_good, "failed": failed}


def check_only(version: Version) -> dict[str, object]:
    """Test one release."""
    failed = failed_check(version)
    return {"newest": version, "result": "broken" if failed else "pass", "failed": failed}


if __name__ == "__main__":
    results = check_newest() if sys.argv[1] == "newest" else check_only(Version(sys.argv[2]))
    for key, value in results.items():
        print(f"{key}={value}")
