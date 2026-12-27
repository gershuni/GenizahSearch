# -*- coding: utf-8 -*-
"""Static AST guard: the desktop Joins Lab must not call any _vs_* private methods.

SC#5 invariant: all actions in the Join Workbench go through public wrappers
(open_anchor_in_puzzle, open_anchor_as_join, etc.). A _vs_* call would couple the
workbench to GenizahGUI private internals.

Pattern source: tests/test_pgp_filter_cascade.py (AST scanner) and
tests/test_web_library_options_no_local.py (file-level offender pattern).
"""
import ast
import pathlib

DESKTOP = pathlib.Path(__file__).parent.parent / "desktop"
LAB = [DESKTOP / "join_workbench.py", *sorted(DESKTOP.glob("joins_*.py"))]


def _iter_calls(tree):
    """Yield (callee_name, lineno) for every Call node in the AST."""
    for node in ast.walk(tree):
        if isinstance(node, ast.Call):
            callee = node.func
            if isinstance(callee, ast.Attribute):
                yield callee.attr, node.lineno
            elif isinstance(callee, ast.Name):
                yield callee.id, node.lineno


def test_no_vs_private_calls_in_the_joins_lab():
    """SC#5: the lab's modules must not call _vs_* private methods directly."""
    offenders = [f"{path.name}:{lineno} {name}()" for path in LAB
                 for name, lineno in _iter_calls(ast.parse(path.read_text(encoding="utf-8"))) if name.startswith("_vs_")]
    assert not offenders, (
        "SC#5 violation: the Joins Lab calls _vs_* private methods:\n" + "\n".join(offenders)
        + "\n\nFix: call the public wrapper (open_anchor_in_puzzle / open_anchor_as_join) instead.")


def test_the_labs_files_are_read():
    assert {"join_workbench.py", "joins_pane.py", "joins_compare.py"} <= {path.name for path in LAB}
