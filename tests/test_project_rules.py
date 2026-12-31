"""Rules from CLAUDE.md that are checked by reading the code.

Where a rule is already broken, the files that break it are listed.  A list may only get shorter: a new
file must follow the rule, and one that has been put right must be taken off the list.
"""

import ast
import sys
from collections import Counter
from functools import cache
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parents[1]

# hgraph is kept to the order engine, so that business rules stay plain Python and a new version of
# hgraph, or another engine, touches few files.  A file added here may need a mypy override as well.
_USES_HGRAPH = {"hgraph_oms/engine.py", "hgraph_oms/engine_graph.py", "hgraph_oms/order_book.py"}

_AI_VENDORS = {"anthropic", "cohere", "google", "groq", "langchain", "litellm", "mistralai", "ollama", "openai"}
_NAMES_AN_AI_VENDOR = {"hgraph_api/services/language_model.py"}

# Calls to sqlite3.connect in each file that does not yet go through hgraph_oms.db.connect
_OPENS_SQLITE_ITSELF = {
    "hgraph_oap_adapter/ev_rate_store.py": 5,
    "hgraph_oap_adapter/order_lifecycle_store.py": 6,
    "hgraph_static_admin/example_code.py": 2,
}

_HAS_NO_PUBLIC_API_LIST = {
    "hgraph_notification/scripts/parse_trade.py",
    "hgraph_trade/__init__.py",
    "hgraph_trade/fpml_xsd_reference_files/__init__.py",
    "hgraph_trade/fpml_xsd_reference_files/fpml_XSD_parser.py",
    "hgraph_trade/hgraph_trade_booker/config.py",
    "hgraph_trade/logging_config/__init__.py",
}


# A sketch of a data structure: notes that cannot be run, despite the file's name
_NOT_PYTHON = "hgraph_trade/fpml_xsd_reference_files/fpml_tag_dict_structure.py"


@cache
def _sources() -> dict[str, ast.Module]:
    """Every module of the platform itself, by path.  Tests and stand-alone scripts are left out."""
    packages = [p.parent for p in _ROOT.glob("hgraph_*/__init__.py")]
    paths = [*_ROOT.glob("*.py"), *(path for package in packages for path in package.rglob("*.py"))]
    names = {p.relative_to(_ROOT).as_posix(): p for p in paths}
    return {name: ast.parse(p.read_text(encoding="utf-8")) for name, p in names.items() if name != _NOT_PYTHON}


def _imports(tree: ast.Module) -> set[str]:
    """The full names of the modules a file imports, wherever in the file it does so."""
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            found.add("." * node.level + (node.module or ""))
    return found


def _importers(packages: set[str]) -> set[str]:
    return {path for path, tree in _sources().items() if {name.split(".")[0] for name in _imports(tree)} & packages}


# Both take their settings from kafka_security.py, which signs in to the broker
_CONNECTS_TO_KAFKA = {
    "hgraph_trade/hgraph_trade_booker/kafka_consumer.py",
    "hgraph_trade/hgraph_trade_booker/kafka_sender.py",
}


def test_kafka_is_only_reached_signed_in():
    assert _importers({"kafka", "confluent_kafka", "aiokafka"}) == _CONNECTS_TO_KAFKA


def test_the_whole_platform_is_read():
    folders = {path.split("/")[0] for path in _sources()}
    assert {p.name for p in _ROOT.glob("hgraph_*") if any(p.rglob("*.py"))} <= folders


def test_hgraph_is_used_only_in_the_order_engine():
    assert _importers({"hgraph"}) == _USES_HGRAPH


def test_sign_in_stands_alone():
    """Other products install it without the rest of the platform, so it may not lean on it."""
    ours = {path.split("/")[0].removesuffix(".py") for path in _sources()} - {"hgraph_sign_in"}
    assert not {path for path in _importers(ours) if path.startswith("hgraph_sign_in/")}


def test_ai_vendors_are_imported_in_one_file():
    assert _importers(_AI_VENDORS) <= _NAMES_AN_AI_VENDOR


@pytest.mark.parametrize("vendor", ["anthropic", "claude", "openai", "gemini", "mistral"])
def test_ai_vendors_are_named_in_one_file(vendor):
    named = {
        path
        for path, tree in _sources().items()
        for node in ast.walk(tree)
        if isinstance(node, (ast.Name, ast.Attribute, ast.Constant)) and vendor in _text(node).lower()
    }
    assert named <= _NAMES_AN_AI_VENDOR


@pytest.mark.parametrize("etrm", ["endur", "openlink", "triplepoint", "allegro", "orchestrade", "amphora"])
def test_no_etrm_is_named(etrm):
    """A customer may use any ETRM, so the code says "ETRM"."""
    assert not {path for path in _sources() if etrm in (_ROOT / path).read_text(encoding="utf-8").lower()}


def _text(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return node.value if isinstance(node, ast.Constant) and isinstance(node.value, str) else ""


def test_databases_are_opened_through_one_module():
    found: Counter[str] = Counter()
    for path, tree in _sources().items():
        if path == "hgraph_oms/db.py":
            continue
        for node in ast.walk(tree):
            if isinstance(node, ast.Attribute) and node.attr == "connect" and _text(node.value) == "sqlite3":
                found[path] += 1
            if isinstance(node, ast.ImportFrom) and node.module == "sqlite3":
                found[path] += sum(alias.name == "connect" for alias in node.names)
    assert dict(found) == _OPENS_SQLITE_ITSELF, "Use hgraph_oms.db.connect; if you removed a call, lower its count here"


def test_modules_import_each_other_by_full_path():
    """Never by its bare name, nor relatively, except where a package gathers up its own modules."""
    broken = set()
    for path, tree in _sources().items():
        beside = {p.stem for p in (_ROOT / path).parent.glob("*.py")} if "/" in path else set()
        beside -= {"__init__", *sys.stdlib_module_names}
        names = {name for name in _imports(tree) if not (name.startswith(".") and path.endswith("/__init__.py"))}
        broken |= {(path, name) for name in names if name.startswith(".") or name.split(".")[0] in beside}
    assert broken == set()


def test_modules_list_their_public_api():
    missing = {
        path
        for path, tree in _sources().items()
        if tree.body
        and not any(
            isinstance(node, (ast.Assign, ast.AnnAssign))
            and "__all__" in {_text(t) for t in (node.targets if isinstance(node, ast.Assign) else [node.target])}
            for node in tree.body
        )
    }
    assert missing == _HAS_NO_PUBLIC_API_LIST


def test_tests_are_functions():
    classes = {
        (path.relative_to(_ROOT).as_posix(), node.name)
        for path in (_ROOT / "tests").rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
        if isinstance(node, ast.ClassDef) and node.name.startswith("Test")
    }
    assert classes == set()
