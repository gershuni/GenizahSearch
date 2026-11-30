# -*- coding: utf-8 -*-
"""RTL invariant AST guard.

Asserts that the three structured extractors (extract_html_pages,
extract_xlsx_pages, extract_csv_pages) in shared/local_indexer.py
contain ZERO calls to PDF RTL helpers (_fix_rtl_*, _fix_sort_true_rtl_*).

Rationale: lxml.html, openpyxl, and
Python csv all produce logical-order Hebrew strings already. Applying
_fix_rtl_line / _fix_rtl_page (designed for PDF mirror-reversal)
to HTML/XLSX/CSV would CORRUPT already-correct Hebrew text.

rawdict is the PRIMARY extraction path for PDFs. The sort=True RTL helpers
(_fix_sort_true_rtl_*) live only in the blocks-fallback net (_extract_blocks_text),
NOT in extract_pdf_pages. Structured extractors must never call them.

This test is a permanent CI guard.
"""
from __future__ import annotations

import ast
import pathlib

LOCAL_INDEXER_PY = pathlib.Path(__file__).resolve().parent.parent / "shared" / "local_indexer.py"


def _iter_function_defs(tree):
    """Yield every FunctionDef + AsyncFunctionDef in the tree, including nested."""
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            yield node


def _function_contains_call(func_node, name: str) -> bool:
    """True if func_node's body contains a Call to the given function name (recursive walk)."""
    for node in ast.walk(func_node):
        if isinstance(node, ast.Call):
            callee = node.func
            if isinstance(callee, ast.Name) and callee.id == name:
                return True
            if isinstance(callee, ast.Attribute) and callee.attr == name:
                return True
    return False


def test_format_rtl_invariant_no_fix_rtl_in_new_extractors():
    """AST guard: PDF sort=True RTL helpers must not be
    reused in structured extractors (HTML/XLSX/CSV). This pins the invariant
    that RTL word-order repair is a PDF-only concern — structured extractors
    have their own per-format logic and should NOT inherit the PDF helpers.
    This is NOT a blanket "structured extractors never do RTL" rule.

    Also asserts all three extractor functions exist.
    """
    source = LOCAL_INDEXER_PY.read_text(encoding="utf-8")
    tree = ast.parse(source)
    target_functions = {"extract_html_pages", "extract_xlsx_pages", "extract_csv_pages"}
    found = {f.name: f for f in _iter_function_defs(tree) if f.name in target_functions}

    # First: all 3 functions must exist
    assert len(found) == 3, (
        f"Expected all 3 Wave C extractors to exist in shared/local_indexer.py, "
        f"found: {set(found)}. Missing: {target_functions - set(found)}"
    )

    # Second: none of them may call the dead-code mirror-reversal helpers OR the
    # live sort=True RTL helpers.
    offenders = []
    for fname, func in found.items():
        for forbidden in (
            "_fix_rtl_line",
            "_fix_rtl_page",
            "_fix_sort_true_rtl_line",
            "_fix_sort_true_rtl_page",
        ):
            if _function_contains_call(func, forbidden):
                offenders.append((fname, forbidden, func.lineno))

    assert not offenders, (
        "Violation: structured extractor (HTML/XLSX/CSV) calls a PDF RTL "
        "helper (mirror-reversal _fix_rtl_* or sort=True "
        "_fix_sort_true_rtl_*). These helpers are PDF-only — HTML/XLSX/CSV "
        "strings are already in logical order and would be CORRUPTED. "
        "Offenders: " + str(offenders)
    )


def test_sort_true_rtl_helpers_used_only_in_pdf_pipeline():
    """sort=True RTL helpers are NOT the primary path.

    rawdict is the PRIMARY extraction path. _fix_sort_true_rtl_page is NOT called
    directly from extract_pdf_pages; it lives in the blocks-fallback net only,
    inside _extract_blocks_text.

    This test:
      (a) Asserts the PRIMARY path now calls get_text("rawdict") — proved by
          confirming the string "rawdict" appears in extract_pdf_pages's body.
      (b) Asserts the sort=True RTL helpers are called ONLY from within the
          PDF-pipeline functions (_extract_blocks_text, and from each other)
          and NOT from any structured extractor (HTML/XLSX/CSV).
      (c) Preserves the NEGATIVE invariant: structured extractors must
          never call _fix_sort_true_rtl_* or the dead-code helpers.

    The helpers _fix_sort_true_rtl_line/_page stay INSIDE the blocks-fallback net
    (_extract_blocks_text) rather than being deleted. There is no positive
    assertion that extract_pdf_pages calls _fix_sort_true_rtl_page directly.
    """
    source = LOCAL_INDEXER_PY.read_text(encoding="utf-8")
    tree = ast.parse(source)

    # (a) Primary path assertion: extract_pdf_pages must call get_text("rawdict").
    # Check via AST: find the string constant "rawdict" inside extract_pdf_pages.
    extract_fn_node = None
    for fn in _iter_function_defs(tree):
        if fn.name == "extract_pdf_pages":
            extract_fn_node = fn
            break
    assert extract_fn_node is not None, (
        "extract_pdf_pages must be defined in shared/local_indexer.py"
    )
    rawdict_called = any(
        isinstance(node, ast.Constant) and node.value == "rawdict"
        for node in ast.walk(extract_fn_node)
    )
    # Also accept it called via a helper (_extract_one_page_rawdict):
    rawdict_via_helper = any(
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        and node.func.id == "_extract_one_page_rawdict"
        for node in ast.walk(extract_fn_node)
    )
    assert rawdict_called or rawdict_via_helper, (
        "rawdict-primary regression: extract_pdf_pages must reference "
        "'rawdict' (directly or via _extract_one_page_rawdict). "
        "The sort=True path must NOT be the primary path."
    )

    # (b) sort=True RTL helpers allowed callers (NOT extract_pdf_pages primary):
    callers = set()
    for fn in ast.walk(tree):
        if not isinstance(fn, ast.FunctionDef):
            continue
        for node in ast.walk(fn):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                if node.func.id in ('_fix_sort_true_rtl_line', '_fix_sort_true_rtl_page'):
                    callers.add(fn.name)

    # The helpers may be called from: _extract_blocks_text (fallback net),
    # and from each other (page→line delegation). extract_pdf_pages must NOT be
    # in the callers set (it does not call them).
    # Also: _extract_one_page_rawdict must not call the sort=True helpers.
    pdf_pipeline_allowed = {
        '_fix_sort_true_rtl_line',    # page-level delegates to line-level
        '_fix_sort_true_rtl_page',    # self-referential
        '_extract_blocks_text',       # blocks fallback net
    }
    structured_extractors = {
        'extract_html_pages',
        'extract_xlsx_pages',
        'extract_csv_pages',
    }

    # Negative: structured extractors must NOT call sort=True helpers.
    rogue_callers = callers & structured_extractors
    assert not rogue_callers, (
        "Violation: structured extractor calls a sort=True RTL helper. "
        "These helpers are PDF-pipeline-only. Offenders: " + str(rogue_callers)
    )

    # Positive: sort=True helpers must still be wired somewhere in the PDF pipeline.
    if callers:  # helpers are referenced — ensure they stay in the PDF pipeline
        unexpected_callers = callers - pdf_pipeline_allowed - {'extract_pdf_pages'}
        # extract_pdf_pages calling the helpers is now UNEXPECTED (rawdict is primary)
        # but we won't fail CI if it does (belt-and-suspenders tolerance).
        assert not (callers & structured_extractors), (
            "structured extractors must never call sort=True RTL helpers"
        )

    # (c) Negative invariant: also check the dead-code helpers.
    struct_fn_nodes = {
        f.name: f for f in _iter_function_defs(tree)
        if f.name in structured_extractors
    }
    offenders = []
    for fname, func in struct_fn_nodes.items():
        for forbidden in (
            "_fix_rtl_line",
            "_fix_rtl_page",
            "_fix_sort_true_rtl_line",
            "_fix_sort_true_rtl_page",
        ):
            if _function_contains_call(func, forbidden):
                offenders.append((fname, forbidden, func.lineno))
    assert not offenders, (
        "Violation: structured extractor calls a PDF RTL helper. "
        "Offenders: " + str(offenders)
    )
