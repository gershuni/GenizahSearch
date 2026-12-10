# -*- coding: utf-8 -*-
"""The website reaches the shared services by their real names: the web/ re-export shims are gone.

When the sidecar services moved into ``shared/``, each left a file under ``web/`` that re-exported
the moved names so ``from web.document_service import ...`` kept working. ``web/nli_crossref_service.py``
was deleted on 2026-12-10 with no importer left, and the other three the same day, once the seven
imports in six website modules and the tests' patch targets named ``shared.*``. This keeps them gone: a file back
at one of these paths, an import of one of these names, or a ``patch("web.<name>. ...")`` target
fails here. A patch target matters as much as an import: ``unittest.mock.patch`` imports the module
it names, so a stray one would only fail once the file is gone -- or would pass against a shim that
came back, while the code under test reads ``shared.*``.
"""
from __future__ import annotations

import ast
import importlib.util
import pathlib
import subprocess
import sys

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
THIS_FILE = "tests/test_no_web_service_shims.py"

# old dotted name -> the module that holds the code
REMOVED: dict[str, str] = {
    "web.corrections_service": "shared.corrections_service",
    "web.document_service": "shared.document_service",
    "web.fjms_service": "shared.fjms_service",
    "web.nli_crossref_service": "shared.nli_crossref_service",
}


def _tracked(pattern: str = "") -> list:
    args = ["git", "ls-files", "-z"] + ([pattern] if pattern else [])
    out = subprocess.run(args, cwd=REPO_ROOT, capture_output=True, check=True).stdout
    return [p for p in out.decode("utf-8", "surrogateescape").split("\0") if p]


@pytest.mark.parametrize("old", sorted(REMOVED))
def test_no_file_at_the_old_path(old):
    rel = old.replace(".", "/") + ".py"
    assert not (REPO_ROOT / rel).exists(), f"{rel} is back; import {REMOVED[old]} instead"
    assert rel not in _tracked()


@pytest.mark.parametrize("old", sorted(REMOVED))
def test_the_old_name_does_not_resolve_and_the_real_one_does(old):
    sys.modules.pop(old, None)
    assert importlib.util.find_spec(old) is None, f"`import {old}` still resolves; use {REMOVED[old]}"
    assert importlib.util.find_spec(REMOVED[old]) is not None


def _from_module(rel: str, node: ast.ImportFrom) -> str:
    """The absolute module a ``from ... import`` names, relative forms resolved against ``rel``."""
    if node.level == 0:
        return node.module or ""
    package = rel[:-3].split("/")[:-1]          # web/components/x.py -> web.components
    base = package[: len(package) - (node.level - 1)]
    return ".".join(base + ([node.module] if node.module else []))


def _offences(rel: str, source: str) -> list:
    out = []
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            out += [(node.lineno, a.name) for a in node.names if a.name in REMOVED]
        elif isinstance(node, ast.ImportFrom):
            # from web.document_service import x / from web import document_service /
            # from .document_service import x and from . import document_service inside web/
            module = _from_module(rel, node)
            if module in REMOVED:
                out.append((node.lineno, module))
            else:
                out += [(node.lineno, f"{module}.{a.name}") for a in node.names
                        if f"{module}.{a.name}" in REMOVED]
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            # patch("web.document_service.get_document_for_fragment"), importlib.import_module(...)
            for old in REMOVED:
                if node.value == old or node.value.startswith(old + "."):
                    out.append((node.lineno, node.value))
    return [f"{rel}:{line} names `{name}`" for line, name in out]


def test_no_tracked_file_names_a_removed_shim():
    found = []
    for rel in _tracked("*.py"):
        if rel == THIS_FILE:
            continue
        source = (REPO_ROOT / rel).read_text(encoding="utf-8", errors="replace")
        # The bare module name, not the dotted one: `from web import fjms_service` holds no
        # "web.fjms_service" text, and is the form a swallowed-ImportError site would use.
        if not any(old.rsplit(".", 1)[1] in source for old in REMOVED):
            continue
        found += _offences(rel, source)
    assert not found, "use the shared.* module instead:\n  " + "\n  ".join(sorted(found))
