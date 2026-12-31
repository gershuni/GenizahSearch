"""No desktop/ module may import genizah_app at MODULE level.

The DESKTOP_MODULES registry covers all 19 desktop/*.py files (18 existing
desktop/update_ui.py, pre-registered for its extraction).

Only module-level (import-time) imports are scanned. Lazy imports inside
function/method bodies are intentional and are NOT flagged (e.g.,
desktop/join_workbench.py:4135 uses a lazy function-body import that
must NOT be flagged).

The helper uses a scope-aware traversal: it descends top-level compound
statements (If/Try/With/For/While/Match/ClassDef bodies) because those
execute at import time, but stops at FunctionDef/AsyncFunctionDef bodies
because those are evaluated lazily at call time.

This is intentionally more thorough than a flat ast.iter_child_nodes scan
(which would miss module-level try: from genizah_app import X patterns).
"""
import ast
import pathlib
import subprocess

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

# Registry: all desktop/*.py modules (including one that is pre-registered).
# desktop/update_ui.py is pre-registered here so the guard auto-enforces the
# moment the file is created — no test edit needed.
DESKTOP_MODULES = [
    "desktop/__init__.py",
    "desktop/browse_prefetch.py",
    "desktop/all_pages.py",              # Browse's All pages: every image beside its text
    "desktop/print_page.py",             # Browse's Print
    "desktop/startup_work.py",
    "desktop/consent_dialog.py",
    "desktop/dialogs_filter.py",
    "desktop/dialogs_scholarly.py",
    "desktop/file_actions.py",
    "desktop/image_loader.py",
    "desktop/image_cache_prune.py",     # the image cache cap: eviction, orphans, Clear (GS-179)
    "desktop/image_cache_settings.py",  # the Clear image cache row of Settings (GS-179)
    "desktop/join_workbench.py",
    "desktop/my_library_tab.py",
    "desktop/pdf_image_controller.py",
    "desktop/pdf_page_renderer.py",
    "desktop/puzzle.py",
    "desktop/puzzle_line_guides.py",     # the puzzle's lines of writing, drawn on past the fragments
    "desktop/puzzle_photos.py",          # what is known of the photographs on the puzzle's canvas
    "desktop/puzzle_true_size.py",       # the puzzle's fragments at one scale
    "desktop/reading_desk_bar.py",       # the Reading Desk's bar, and the way in to it
    "desktop/reading_desk_images.py",    # the Reading Desk's image side, three views (GS-294)
    "desktop/reading_desk_puzzles.py",   # the Reading Desk's puzzle images (GS-294)
    "desktop/reading_desk_text.py",      # the Reading Desk's text side, a document's text once (GS-307)
    "desktop/result_dialog.py",
    "desktop/settings_dialogs.py",
    "desktop/settings_ask_again.py",     # Settings, General: "Do not ask again" answers asked again
    "desktop/settings_search_tab.py",    # Settings, Search: the variant search settings
    "desktop/variant_pairs_dialog.py",   # Settings, Search: the pairs at each level
    "desktop/telemetry.py",
    "desktop/title_helpers.py",
    "desktop/ui_widgets.py",
    "desktop/update_ui.py",   # pre-registered; skip-until-exists guard
    "desktop/index_rebuild_bar.py",   # Index rebuild beside the live one: the main-window line
    "desktop/viewers.py",
    "desktop/viewer_shelf.py",           # the viewer's previous / next shelfmark on the shelf
    # Registered (repo-structure): these five had no guard before the
    # registry-completeness test below existed.
    "desktop/passage_lifecycle.py",
    # Letter-level search for My Library.
    "desktop/passage_local.py",
    # "Also very short passages": the staged second search.
    "desktop/passage_staged.py",
    "desktop/parallels_tab.py",          # the Parallels tab: former name, Search again
    "desktop/theme.py",                  # the application stylesheet and the button roles
    "desktop/box_style.py",              # check boxes and radio buttons that show in a dark window
    # Marked words (*word*) in letter-level results.
    "desktop/passage_cues_view.py",
    # The "?" beside a search option, and its popup.
    "desktop/option_help.py",
    "desktop/passage_witnesses.py",
    "desktop/passage_workers.py",
    "desktop/widgets/__init__.py",
    "desktop/widgets/line_number_text_edit.py",
    # Moved out of the repository root (repo-structure, Stage 2 trial).
    "desktop/column_filter_dialog.py",
    # Stage 2 batch 1: the desktop-only root modules.
    "desktop/corrections_client.py",
    "desktop/corrections_ui.py",
    "desktop/filter_text_dialog.py",
    "desktop/gui_threads.py",
    "desktop/list_filter_dialog.py",
    "desktop/supabase_corrections_client.py",
    # The Composition tree/viewer filter rule.
    "desktop/comp_view_filter.py",
    "desktop/compound_ui.py",
    # layout for low-resolution / high-zoom screens.
    "desktop/column_chooser.py",
    "desktop/widgets/flow_layout.py",
    "desktop/widgets/list_switch.py",   # a short list as buttons side by side
    "desktop/widgets/overflow_row.py",
    "desktop/widgets/tab_order.py",      # Tab in layout order
    "desktop/widgets/filter_chip.py",   # removable filter chips
    "desktop/widgets/info_bar.py",      # the one notification bar over the tabs
    # the side menu, the optional second menu layout.
    "desktop/widgets/side_nav.py",
    "desktop/widgets/icons.py",
    "desktop/widgets/shelfmark_tree_picker.py",  # Pick from the shelf (shelf tree picker)
    "desktop/widgets/shelf_pick_button.py",  # the hosts' "Pick from the shelf" button
    "desktop/go_to_dialog.py",           # the Go to box (Ctrl+G)
    "desktop/top_go_to.py",              # Go to beside the tabs
    "desktop/shortcuts_dialog.py",       # the keyboard shortcuts card (Ctrl+/)
    "desktop/help_window.py",            # Help.html beside the program: contents, Find, A-/A+
    "desktop/startup_tips.py",           # one tip at each start
    "desktop/marks_legend.py",           # the Genuzot marks legend "?" (GS-274)
    "desktop/catalog_in_info.py",  # a Catalog search's result: its words in the info pane, and the box
    "desktop/info_html.py",      # the info pane's pages
    "desktop/info_pane.py",      # what is known about a manuscript, in one pane
    "desktop/library_links.py",  # a manuscript's pages on its library's website
    "desktop/back_to_viewer.py",  # Browse's way back to the Manuscript Viewer it was opened from
    "desktop/row_icons.py",      # a list's icons, on the row under the pointer
    "desktop/viewer_bars.py",    # the Manuscript Viewer's bars and its three panes
    "desktop/visual_similarity_button.py",  # "Visual Similarity (N)" in Browse and the viewer
    "desktop/word_place_mark.py",  # how a marked word is drawn on the image, and the reader's choices of it
    "desktop/word_places.py",  # Browse and the Manuscript Viewer: a word's place on the image, and the word at a place
    "desktop/word_places_views.py",  # the same on the Reading Desk and in All pages
    "desktop/reading_differences.py",  # Browse: where the page's automatic readings differ
    "desktop/image_scale.py",  # the scale bar on an image, and what the tools that measure on it ask
    "desktop/over_image.py",     # what lies on an image with buttons of its own, and can be closed
    "desktop/image_measure.py",  # Measure: a drag, and a press on a line of writing
    "desktop/image_turn.py",  # the slider that turns an image
    "desktop/measure_spacing.py",  # the reader's own measurement of the lab's fragment
    "desktop/image_tool.py",     # a tool of one image: on and off, the pointer, and the image stays where it is
    "desktop/image_tag.py",      # what a tool says on the image: off the writing, moved, closed
    "desktop/gap_tool.py",       # what fits in a gap: a drag, words to try, copies of the scribe's own
    "desktop/help_button.py",            # the "?" opening Help at a section; F1 in a window of its own
    "desktop/version_history.py",        # a version's changes in words + update notes
    "desktop/show_me.py",                # the ring a tip and the tour point with
    "desktop/new_controls.py",  # the dot on a new control, for a while
    "desktop/notice_order.py",           # one notice bar at a time over the tabs
    "desktop/whats_new.py",              # what is new to this user
    "desktop/whats_new_tour.py",         # What's New: the bar and the tour
    "desktop/tour_examples.py",          # the manuscript and the search the tour opens by itself
    "desktop/whats_new_window.py",       # What's New: the window
    "desktop/search_scope.py",           # Focus Search, one scope per tab (GS-13)
    "desktop/search_run.py",             # the search worker's Stop / New / Close (GS-14)
    "desktop/regex_switch.py",           # the Advanced row's Regex switch (the mode list's hidden row)
    "desktop/variant_choice.py",         # Fuzzy beside the Variants levels (the mode list's hidden row)
    "desktop/search_row1.py",            # PGP Tags keeps the mode list and its "?" in row 1
    "desktop/result_view.py",            # filters, counts and export over the whole list (GS-9)
    "desktop/search_export.py",          # the Search export's snapshot, worker and order (GS-9)
    # one running copy per data folder.
    "desktop/single_instance.py",
    "desktop/shelfmark_picker.py",      # catalogue-shelfmark picker
    # the list syncs, one at a time, off the UI thread.
    "desktop/lists_sync_runner.py",
    # the Community tab: its requests on a worker (GS-78), its pictures, its saving, its panes,
    # and the "Comment or ask" window and the form of a post.
    "desktop/community_refresh.py",
    "desktop/community_pictures.py",
    "desktop/community_actions.py",
    "desktop/community_manuscript.py",
    "desktop/community_parts.py",
    "desktop/community_panes.py",
    "desktop/community_tab.py",
    "desktop/community_share.py",
    # The website-removal prompt of the list sync.
    "desktop/lists_web_removals_dialog.py",
    # no running QThread is destroyed at exit.
    "desktop/qthread_exit.py",
    # Joins Lab and refinement replays search with their own variant settings.
    "desktop/variant_run_settings.py",
    # the "Quoting texts..." dialog, kept out of compound_ui.py so
    # that pure-widgets module stays free of network code.
    "desktop/quoting_texts_dialog.py",
    # Qt's own Hebrew strings (Yes / No / OK / Cancel buttons).
    "desktop/qt_translations.py",
    # export saves that ask when the file is open in Word or Excel.
    "desktop/export_save.py",
    # the scholarly transcriptions' index, built and promoted in the background.
    "desktop/editions_index.py",
    # MiDRASH-Dicta: its index, and its text in the version choosers.
    "desktop/readings_index.py",
    "desktop/readings_view.py",
    # a search hit opens on its scholarly transcription, its match marked.
    "desktop/edition_view.py",
    # Browse's search hit: the folio a result opened on, its hit scrolled to, kept out of
    # genizah_app.py (tests/test_size_ratchet.py).
    "desktop/browse_hit.py",
    # Editing a page in Browse and the Manuscript Viewer: when it ends, what Exit Edit gives back,
    # and which page's versions the "Version" chooser holds.
    "desktop/edit_mode.py",
    "desktop/widgets/line_ends.py",
    # Browse's volume list and its record line's note at every text size, kept out of
    # genizah_app.py (tests/test_size_ratchet.py).
    "desktop/browse_toolbar.py",
    "desktop/bar_lines.py",            # a bar whose buttons give up their words before it wraps
    "desktop/shelfmark_lookup.py",      # a typed shelfmark, looked up while the window goes on
    "desktop/browse_bars.py",           # Browse's card, page bar and text head
    "desktop/catalog_browse.py",        # Browse by Identification: its card, column, results line, table
    "desktop/catalog_list.py",          # the manuscripts it lists, in three views, and the ones ticked
    "desktop/catalog_chosen.py",        # what is done with a manuscript of the list and with the ticked
    "desktop/catalog_excel.py",         # the Excel file of the ones ticked
    "desktop/catalog_window.py",        # the list gone through in the Manuscript Viewer
    "desktop/catalog_start.py",         # the page it begins with
    "desktop/catalog_warmup.py",        # what that tab and the criteria chips read ahead at start-up
    # the search mode combo's rows and the catalogue text search.
    "desktop/catalog_search.py",
    # the Search tab's Transcriptions choice, and its "Matched in" filter and the
    # Printed filter's counts, kept out of genizah_app.py (tests/test_size_ratchet.py).
    "desktop/search_sources.py",
    "desktop/empty_search_offers.py",
    "desktop/result_filters.py",
    # the Search tab's results line above the table: the count and the result filters.
    "desktop/search_results_line.py",
    "desktop/search_bars.py",            # the Search tab's rows above it, and its chips
    "desktop/search_chips.py",
    "desktop/search_idle.py",            # what stands in the table's place while it has no rows
    "desktop/start_page.py",             # that page, and Browse's with nothing open
    "desktop/browse_idle.py",
    "desktop/browse_info.py",
    "desktop/search_hints.py",           # what the search did by itself: a shelfmark, near spellings
    # the research-data update: verified downloads, progress, Cancel and a summary.
    "desktop/data_update.py",
    "desktop/data_manager.py",
    # the data windows' wording: right-to-left isolates for figures, plain network errors.
    "desktop/data_wording.py",
    "desktop/index_download.py",
    "desktop/index_install.py",
    # the letter-level index's download, swapped in through passage_lifecycle.
    "desktop/passage_download.py",
    # the question when the letter-level index is missing: download, build here, or later.
    "desktop/passage_offer.py",
    # the same question for My Library's index, which can also search the Genizah alone.
    "desktop/passage_local_question.py",
    # what a letter-level build's end says when it brings no new index.
    "desktop/passage_build_end.py",
    # the first run without research data: one question, then the Data Manager.
    "desktop/first_run_data.py",
    # an offline data pack: From a folder or zip file, and the pack files beside the program.
    "desktop/offline_pack.py",
    # the Lists tab's export, every file through export_save.save_export.
    "desktop/list_export.py",
    # the Lists tab's colours: the icon in the list's colour, the name in a shade that reads.
    "desktop/lists_look.py",
    # the results table: the hits' ground, the selected row's tint, whole words, the widths.
    "desktop/result_table.py",
    # crash_log.txt: the data folder, or the base folder before the start gate.
    "desktop/crash_log.py",
    # the start gate: the data folder's state, its dialogs, and the three locks.
    "desktop/data_location_gate.py",
    # Settings, Data & Index: where the data is kept, what it uses, its drive's free space.
    "desktop/data_location_box.py",
    # the checks of a folder chosen for the research data (network, FAT, nested, room...).
    "desktop/data_location_pick.py",
    # the move of the research data: copy, check, switch, delete, and every recovery (no window).
    "desktop/data_move.py",
    # the move's window: its progress, Cancel until the switch, and what it says at the end.
    "desktop/data_move_window.py",
    # asking for a move in Settings: the folder's questions, the confirmation, written at exit.
    "desktop/data_move_ask.py",
    # the Joins Lab's small pieces: labels, buttons, drop-downs, boxes of words, cards, pictures.
    "desktop/joins_parts.py",
    # the lab's searches in words: a line in the Advanced syntax, the sentence that says it (no Qt).
    "desktop/joins_sentence.py",
    # what a result of the lab shows of its text, and which words it marks (no Qt).
    "desktop/joins_marks.py",
    # "Search the texts": simple or line by line, the leaf's other side, the options.
    "desktop/joins_search_form.py",
    # "Fill in the missing words": the fragment's lines, with a place to write at every tear.
    "desktop/joins_fill_form.py",
    # The rest of the lab: what works in the background, the three ways to look, the list of results with
    # its filters, the fragment at work, one page's image and text, Compare, and the start page.
    "desktop/joins_workers.py",
    "desktop/joins_find.py",
    "desktop/joins_filters.py",
    # line spacing and "perhaps the same book": on each result, in Compare, and over the results.
    "desktop/joins_measures.py",
    "desktop/joins_results.py",
    "desktop/joins_pane.py",
    "desktop/joins_page_pane.py",
    "desktop/joins_fragment_panel.py",
    "desktop/joins_compare.py",
    "desktop/joins_pair.py",  # Compare's two images at one scale
    "desktop/joins_line_guides.py",  # and their lines drawn on
    "desktop/joins_start.py",
    # the "Version" list over a page's text outside Browse and the Manuscript Viewer: the lab's.
    "desktop/page_versions.py",
]

# Compound statement types whose bodies run at import time
# (we DO descend into these to catch guarded back-edges like
# try: from genizah_app import X / if cond: import genizah_app)
_IMPORT_TIME_COMPOUND = (
    ast.If,
    ast.For,
    ast.AsyncFor,
    ast.While,
    ast.With,
    ast.AsyncWith,
    ast.Try,
    ast.ClassDef,
)
# Python 3.11+ TryStar (ExceptGroup / try*)
if hasattr(ast, "TryStar"):
    _IMPORT_TIME_COMPOUND = _IMPORT_TIME_COMPOUND + (ast.TryStar,)
# Python 3.10+ Match
if hasattr(ast, "Match"):
    _IMPORT_TIME_COMPOUND = _IMPORT_TIME_COMPOUND + (ast.Match,)

# Function bodies are evaluated lazily — stop here
_LAZY_SCOPE = (ast.FunctionDef, ast.AsyncFunctionDef)


def _collect_stmt_lists(node):
    """Yield every statement list that executes at import time under *node*.

    Recurses into import-time compound statements but NOT into function bodies.
    """
    if isinstance(node, _LAZY_SCOPE):
        return  # lazy scope — do not descend

    # For a Module or compound statement, yield each child statement list
    if isinstance(node, ast.Module):
        yield node.body
    elif isinstance(node, ast.If):
        yield node.body
        yield node.orelse
    elif isinstance(node, (ast.For, ast.AsyncFor, ast.While)):
        yield node.body
        yield node.orelse
    elif isinstance(node, (ast.With, ast.AsyncWith)):
        yield node.body
    elif isinstance(node, ast.Try):
        yield node.body
        for handler in node.handlers:
            yield handler.body
        yield node.orelse
        yield node.finalbody
    elif hasattr(ast, "TryStar") and isinstance(node, ast.TryStar):
        yield node.body
        for handler in node.handlers:
            yield handler.body
        yield node.orelse
        yield node.finalbody
    elif hasattr(ast, "Match") and isinstance(node, ast.Match):
        for case in node.cases:
            yield case.body
    elif isinstance(node, ast.ClassDef):
        yield node.body


def _has_module_level_genizah_app_import(source: str) -> list[int]:
    """Return line numbers of module-level (import-time) genizah_app imports.

    Uses a scope-aware traversal that descends into import-time compound
    statements (If/Try/With/For/While/Match/ClassDef) but NOT into
    FunctionDef/AsyncFunctionDef bodies — lazy imports there are intentional.

    Never uses bare ast.walk (which would descend into function bodies
    and produce false positives for legitimate lazy back-edges).
    """
    try:
        tree = ast.parse(source)
    except SyntaxError:
        return []

    violations = []

    def _visit_stmts(stmts):
        for stmt in stmts:
            # Check if this statement itself is an import
            if isinstance(stmt, ast.ImportFrom):
                if stmt.module == "genizah_app" or (
                    stmt.module is not None and stmt.module.startswith("genizah_app.")
                ):
                    violations.append(stmt.lineno)
            elif isinstance(stmt, ast.Import):
                for alias in stmt.names:
                    if alias.name == "genizah_app" or alias.name.startswith(
                        "genizah_app."
                    ):
                        violations.append(stmt.lineno)
            # Recurse into import-time compound statement bodies
            if isinstance(stmt, _IMPORT_TIME_COMPOUND) and not isinstance(
                stmt, _LAZY_SCOPE
            ):
                for child_stmts in _collect_stmt_lists(stmt):
                    _visit_stmts(child_stmts)

    _visit_stmts(tree.body)
    return violations


@pytest.mark.parametrize("rel_path", DESKTOP_MODULES)
def test_no_module_level_genizah_app_import(rel_path):
    """Strict: desktop/ module must not import genizah_app at module level.

    Modules that are pre-registered in DESKTOP_MODULES but not yet created
    (e.g., desktop/update_ui.py registered before it is
    created) are skipped with a descriptive message.  Once the file
    exists, the test automatically becomes enforcing with no code change needed.
    """
    path = REPO_ROOT / rel_path
    if not path.exists():
        pytest.skip(
            f"{rel_path} not yet created (pre-registered); "
            "this test will become enforcing automatically once the file exists."
        )
    source = path.read_text(encoding="utf-8")
    violations = _has_module_level_genizah_app_import(source)
    assert not violations, (
        f"{rel_path} imports genizah_app at module level on lines {violations}. "
        "Violation: desktop/ modules must be import-cycle-free. "
        "Use lazy imports inside method bodies if genizah_app symbols are needed, "
        "or retarget to the shared/ module that owns the symbol."
    )


def test_guard_catches_top_level_guarded_import():
    """Guard catches a top-level try:-guarded back-edge import.

    A module-level try: from genizah_app import X is an import-time
    back-edge and MUST be flagged, even though it is nested inside a try block.
    """
    source = (
        "import os\n"
        "try:\n"
        "    from genizah_app import Config\n"
        "except ImportError:\n"
        "    Config = None\n"
    )
    violations = _has_module_level_genizah_app_import(source)
    assert violations, (
        "Guard did not catch a module-level try:-guarded 'from genizah_app import Config'. "
        "The scope-aware traversal must descend into ast.Try bodies."
    )


def test_guard_ignores_lazy_function_body_import():
    """Guard does NOT flag a lazy import inside a function body.

    Function-body imports are evaluated lazily at call time, not at import
    time. These are intentional patterns (e.g., desktop/join_workbench.py:4135)
    and must not be flagged.
    """
    source = (
        "import os\n"
        "\n"
        "def f():\n"
        "    from genizah_app import _build_search_results_xlsx_bytes\n"
        "    return _build_search_results_xlsx_bytes\n"
    )
    violations = _has_module_level_genizah_app_import(source)
    assert violations == [], (
        f"Guard incorrectly flagged a function-body lazy import: lines {violations}. "
        "FunctionDef bodies must be excluded from the import-time traversal."
    )


# ---------------------------------------------------------------------------
# Registry completeness (repo-structure)
#
# DESKTOP_MODULES is a hand-maintained list, and a list protects only the modules somebody remembered to
# add: five desktop/ files (the passage_* trio and widgets/) and 77 shared/ files had no guard
# until this test existed. Every tracked *.py under desktop/ must be registered; a new file fails
# here until it is, and a registered file with a real module-level back-edge fails the
# per-module test above -- never silently.
# ---------------------------------------------------------------------------

def _tracked_python_files(prefix: str) -> set[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z", prefix], cwd=REPO_ROOT, capture_output=True, check=True,
    ).stdout.decode("utf-8", "surrogateescape")
    return {p for p in out.split("\0") if p.endswith(".py")}


def test_registry_covers_every_tracked_module():
    missing = sorted(_tracked_python_files("desktop") - set(DESKTOP_MODULES))
    assert not missing, (
        f"{missing} are tracked under desktop/ but not registered in DESKTOP_MODULES; add them so the "
        "back-edge guard covers them (a real back-edge then fails the per-module test, not this one)."
    )


def test_registry_has_no_stale_entries():
    """A registered path that git does not track is a leftover (or a pre-registration that never
    happened); the per-module test would skip it forever."""
    stale = sorted(set(DESKTOP_MODULES) - _tracked_python_files("desktop"))
    assert not stale, f"{stale} are registered in DESKTOP_MODULES but not tracked under desktop/"
