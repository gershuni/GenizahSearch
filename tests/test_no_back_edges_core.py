"""No extracted shared/ module may import genizah_core at module level.

The EXTRACTED_MODULES registry grows as modules are extracted:
  shared/config.py
  (add entries here as modules are extracted)
  ...

Only module-level (import-time) imports are scanned. Lazy imports inside
function/method bodies are intentional and are NOT flagged.

The helper uses a scope-aware traversal: it descends top-level compound
statements (If/Try/With/For/While/Match/ClassDef bodies) because those
execute at import time, but stops at FunctionDef/AsyncFunctionDef bodies
because those are evaluated lazily at call time.

This is intentionally more thorough than a flat ast.iter_child_nodes scan
(which would miss module-level try: from genizah_core import X patterns).
"""
import ast
import os
import pathlib
import subprocess

import pytest

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent

# Registry: add one entry per module as it is extracted.
# Config only.
# browse_map_utils, text_normalize, variants, responsa, codicological, joins_manager, lists_manager
# metadata_manager, indexer
# lab_settings, lab_engine, search_engine (the skip-until-exists guard handles not-yet-created modules).
EXTRACTED_MODULES = [
    "shared/config.py",
    "shared/browse_map_utils.py",
    "shared/misbound_volumes.py",
    "shared/text_normalize.py",
    "shared/variants.py",
    # Stage 2 batch 2: moved out of the repository root.
    "shared/genizah_translations.py",
    "shared/lists_sync.py",
    "shared/pgp_tag_translations.py",
    "shared/sefaria_utils.py",
    "shared/unified_variants.py",
    "shared/responsa.py",
    "shared/responsa_match.py",      # Responsa: the word compiler
    "shared/codicological.py",
    "shared/joins_manager.py",
    "shared/lists_manager.py",
    "shared/metadata_manager.py",
    "shared/indexer.py",
    "shared/index_seams.py",         # Responsa: seams, reversed words
    "shared/index_format.py",        # Responsa: the format marker
    "shared/index_swap.py",          # Index rebuild beside the live one: staging, swap, recovery
    "shared/index_build_progress.py",  # Index rebuild: one fraction and estimate for the bar
    "shared/lab_settings.py",
    "shared/lab_engine.py",
    "shared/search_engine.py",
    # Registered (repo-structure): every other tracked shared/*.py. They
    # were extracted or created after the phase-by-phase list above stopped growing, and the
    # registry-completeness test below now makes forgetting one impossible.
    "shared/__init__.py",
    "shared/api_errors.py",
    "shared/background_removal.py",
    "shared/browse_service.py",
    "shared/canonical_works.py",
    "shared/compound_query.py",
    "shared/corrections_service.py",
    "shared/dicta_client.py",
    "shared/discovery_band_labels.py",
    "shared/discovery_display_strings.py",
    "shared/discovery_errors.py",
    "shared/discovery_family.py",
    "shared/discovery_grouping.py",
    "shared/discovery_locus.py",
    "shared/discovery_main_pool.py",
    "shared/discovery_novelty.py",
    "shared/discovery_panel_model.py",
    "shared/discovery_relation_matrix.py",
    "shared/discovery_service.py",
    "shared/discovery_surface_projection.py",
    "shared/discovery_visibility.py",
    "shared/document_service.py",
    "shared/docx_export.py",
    "shared/domain_hierarchy.py",
    "shared/catalog_shelfmark.py",       # catalogue shelfmarks
    "shared/catalog_numbers.py",         # catalogue criteria
    "shared/catalog_criteria.py",        # catalogue criteria
    "shared/catalog_text_normalize.py",  # catalogue text search keys
    "shared/catalog_text_service.py",    # catalogue text search sidecar reader
    "shared/catalog_text_rows.py",       # catalogue text search result rows
    "shared/near_spellings.py",          # catalogue near spellings
    "shared/shelfmark_tree_service.py",  # shelf tree sidecar reader
    "shared/word_positions.py",  # a transcription's words matched to their places on the photograph
    "shared/word_positions_service.py",  # word positions sidecar reader
    "shared/reading_differences.py",  # the words of a page's automatic reading that its other readings do not have
    "shared/image_scale.py",             # the size of a photograph in millimetres, for a scale on it
    "shared/manchester_scale.py",        # the same for Manchester, by the ruler in each photograph
    "shared/line_spacing.py",            # how far apart the lines of two manuscripts stand
    "shared/line_guides.py",             # where a page's lines of writing go on past the writing
    "shared/same_book.py",               # whether two manuscripts may be leaves of one book
    "shared/lab_measures.py",            # what the Joins Lab says of these two, and the reader's own measurement
    "shared/line_measure.py",            # a photograph's lines of writing: lengths, distances, written area
    "shared/fgp_writing.py",             # FGP's measurements of a page's writing
    "shared/image_ruler.py",             # the scale bar's and the measuring line's sums, as the website's
    "shared/line_press.py",              # a line of writing pressed on the image: which, its letters, its words
    "shared/gap_letters.py",             # how many letters of a page's hand fit a gap in it
    "shared/image_tag.py",               # where a tag on an image stands, off the writing
    "shared/gap_tool.py",                # what fits in a gap: what the two apps' tools have in common
    "shared/shelfmark_tree_view.py",     # shelf tree names, starts, places for both apps
    "shared/shelfmark_tree_columns.py",  # the picker columns both apps draw
    "shared/shelfmark_tree_selection.py",  # the picker's multiple choice, both apps
    "shared/shelfmark_tree_limits.py",   # the picker's limits and chip names, both apps
    "shared/shelfmark_tree_details.py",  # the picker's details pane, both apps
    "shared/shelfmark_tree_signs.py",    # the signs on the picker's rows, both apps
    "shared/shelfmark_tree_rows.py",  # the picker's table and thumbnail views, both apps
    "shared/catalog_start.py",        # Browse by Identification's first choices, both apps
    "shared/best_text.py",            # the text a page opens on and whose it is, for the lists
    "shared/background_work.py",      # startup builds give way to searches
    "shared/results_count.py",        # the results count's wording, both apps
    "shared/fuzzy_profiles.py",       # the recall harness's candidate Fuzzy variants (off by default)
    "shared/edition_search_text.py",     # editions search: an edition's search text
    "shared/editions_indexer.py",        # editions search: the editions index builder
    "shared/tantivy_commit.py",          # an index commit Windows refused, tried again
    "shared/editions_search.py",         # editions search: switch, source choice, grouping
    "shared/new_readings.py",            # the second automatic transcription, in dated batches (preview)
    "shared/readings_data.py",           # its data file, and the index the desktop builds from it
    "shared/new_pages.py",               # its pages that MiDRASH-v0.8 has no text of
    "shared/text_corrections.py",        # corrections to MiDRASH's own transcriptions
    "shared/editions_preview.py",        # editions search: the first grouped rows while it runs
    "shared/gc_pause.py",                # the collector paused while many rows are made
    "shared/edition_target.py",          # editions search: opening a hit on its edition
    "shared/cudl_identity.py",           # structural CUDL identity
    "shared/arabic_normalize.py",        # Arabic dictionary readings and keys
    "shared/arabic_method.py",           # Arabic layer method v1-v4 (served and measured)
    "shared/arabic_service.py",          # Arabic (Lane) sidecar reader
    "shared/blau_normalize.py",          # Blau dictionary lookup keys
    "shared/blau_service.py",            # Blau dictionary sidecar reader
    "shared/dictionary_switch.py",       # the dictionaries' switches: on, off, or editors only
    "shared/friedman_service.py",        # Friedman dictionary sidecar reader and expression search
    "shared/ja_expression.py",           # the expression search's keys, matcher and tiers, shared by Blau's and Friedman's readers
    "shared/ja_roots.py",                # a typed root's dots and stems, and the (root, stem) pair, shared by Blau's and Friedman's readers
    "shared/ja_verb_forms.py",           # the forms of a verb stem, and which listed stem a word belongs to
    "shared/quick_open.py",              # the desktop Go to box (Ctrl+G)
    "shared/keyboard_layout.py",         # the /search box's wrong-layout suggestion
    "shared/search_box_input.py",        # what a search or go-to box holds (moved from web/)
    "shared/empty_search_offers.py",     # what an empty text search offers next, in order
    "shared/search_mode_signs.py",       # the search-mode signs ($, #, %...), one table for every box
    "shared/line_marks.py",              # the | a reader types for a line's start or end
    "shared/title_filter.py",            # the title filter's modes (exact phrase / all / any words), both apps
    "shared/torn_lines.py",              # the other piece of a torn leaf, from the words at the tear
    "shared/query_clean.py",             # invisible format characters removed from a pasted query
    "shared/whats_new_history.py",       # What's New in every version
    "shared/whats_new_data.py",          # its entries
    "shared/bodleian_images.py",         # the one client of the Bodleian's image host (GS-255)
    "shared/library_images.py",          # a library's own image of a page, where NLI's does not load
    "shared/exclusion_service.py",
    "shared/export_dossier.py",
    "shared/export_utils.py",
    "shared/fgp_service.py",
    "shared/fgp_marks_legend.py",      # the Genuzot marks legend (GS-274)
    "shared/first_language.py",        # the installed program's first interface language (decision 0013)
    "shared/fist_cudl_bridge.py",
    "shared/fjms_service.py",
    "shared/joins_lab.py",
    "shared/library_manifests.py",      # the record page's library files
    "shared/local_index_leases.py",
    "shared/local_indexer.py",
    "shared/local_indexer_migrations.py",
    "shared/local_indexer_rtl.py",
    "shared/local_sys_id.py",
    "shared/manuscript_details.py",
    "shared/catalog_in_info.py",         # where a Catalog search's words stand in it
    "shared/codex_contents.py",          # the works of a codex, for the Info pane of both apps
    "shared/manuscript_info.py",         # everything known about a manuscript, gathered for the desktop's Info pane
    "shared/manuscript_bibliography.py",  # its two bibliographies as one list
    "shared/manuscript_record.py",     # the plain record page's record
    "shared/nli_circuit_breaker.py",
    "shared/host_circuit_breaker.py",   # a circuit breaker per upstream host (GS-111)
    "shared/nli_crossref_service.py",
    "shared/page_texts.py",            # every text of a page, for the plain pages
    "shared/nli_fetch.py",
    "shared/option_help.py",          # what each search option does: its "?" text, both apps
    "shared/help_source.py",          # the Help of both apps, read from shared/help/*.md
    "shared/parallels_service.py",
    "shared/passage_builder.py",
    "shared/passage_corpus.py",
    "shared/passage_cues.py",          # marked words of a letter-level search
    "shared/passage_fusion.py",
    "shared/passage_hygiene.py",
    "shared/passage_index.py",
    "shared/passage_local_corpus.py",
    "shared/passage_normalize.py",
    "shared/passage_pages.py",
    "shared/passage_parallels.py",
    "shared/passage_policy.py",
    "shared/passage_quoted.py",        # the Quoted texts rule of a letter-level search
    "shared/passage_search.py",
    "shared/passage_stages.py",
    "shared/passage_witness_source.py",
    "shared/pause_gate.py",
    "shared/posthog_server.py",
    "shared/puzzle_export.py",
    "shared/puzzle_image_ids.py",       # saved fragments' NLI ids found again by their page (GS-318)
    "shared/puzzle_image_service.py",
    "shared/puzzle_line_guides.py",      # the puzzle's lines of writing, drawn on past a fragment
    "shared/puzzle_model.py",
    "shared/puzzle_publish_service.py",
    "shared/puzzle_service.py",
    "shared/puzzle_true_size.py",        # the puzzle's fragments at one scale
    "shared/reading_desk_document.py",  # the desk's document mode, both apps: a document's text once (GS-307)
    "shared/reading_desk_model.py",
    "shared/reading_desk_puzzles.py",   # the desk's puzzle images: which puzzles, which shown (GS-294)
    "shared/reading_desk_views.py",     # the desk's three image views (GS-294)
    "shared/refinement.py",
    "shared/research_limits.py",
    "shared/research_worker.py",
    "shared/retrieval_adapters.py",
    "shared/retrieval_eval.py",
    "shared/search_regex.py",
    "shared/search_mode_examples.py",    # the search box's lead text and example query per mode
    "shared/search_serializer.py",
    "shared/search_tokenizer.py",
    "shared/snippet_hit.py",             # where a result's hit stands, by its snippet's words
    "shared/image_note.py",              # an image without a transcription was asked for
    "shared/text_changes.py",            # what a correction changed, word by word
    "shared/community.py",               # what readers made, as both apps show it
    "shared/community_notices.py",       # what is new for one reader
    "shared/community_store.py",         # what a reader saves
    "shared/community_words.py",         # how it is said
    "shared/session_persistence.py",
    "shared/shelfmark_alias.py",         # a loose shelfmark's catalogue spellings
    "shared/heading_shelfmark.py",       # a numberless shelfmark's heading on the website
    "shared/shown_shelfmark.py",         # which of a record's call numbers the apps show
    "shared/current_shelfmarks.py",      # which of a library's two numbers of a manuscript is in use
    "shared/same_manuscript.py",         # a manuscript the catalogue has twice
    "shared/bibliography_names.py",      # an article's name with its letters, and in the other language
    "shared/fgp_page_headings.py",       # the page's part of a transcription of many pages
    "shared/shelfmark_bridge.py",
    "shared/supabase_provider.py",
    "shared/synthetic_sys_id.py",
    "shared/sys_id_patterns.py",
    "shared/thread_local_db.py",
    "shared/transcription_credits.py",
    "shared/transcription_service.py",
    "shared/translation_qc.py",
    "shared/translation_service.py",
    "shared/upstream_fetch.py",         # guarded library-host fetches and their timeouts (GS-111)
    "shared/url_hosts.py",
    "shared/visual_similarity_service.py",
    # genizahsearch.com page links for the desktop.
    "shared/web_links.py",
    # crash-safe writes for config.pkl, lang.pkl and lists.pkl.
    "shared/atomic_io.py",
    # Window placement shared by both composition engines.
    "shared/composition_windows.py",
    # Composition chunk method: phrase-ranked candidates and their switch.
    "shared/composition_phrase.py",
    "shared/composition_phrase_switch.py",
    # Regex mode's candidate query that cannot lose a match.
    "shared/regex_prefilter.py",
    # the Joins Lab Compare window's info line and links (web + desktop).
    "shared/fragment_details.py",
    # the parsed NLI MARC / manifest answers kept on disk for an NLI outage.
    "shared/nli_metadata_store.py",
    # The desktop's research-data update list: signed, verified, its floors and the catalogue.
    "shared/data_catalog.py",
    "shared/data_http.py",
    "shared/data_manifest.py",
    "shared/offline_pack.py",
    "shared/data_signing.py",
    "shared/data_signing_keys.py",
    "shared/data_state.py",
    # Every path under the program's per-user folder (Config imports it).
    "shared/data_location.py",
    # The prebuilt search index: its build record, its package.
    "shared/index_package.py",
    "shared/index_provenance.py",
    # The letter-level index's package.
    "shared/passage_package.py",
    # The addresses of MiDRASH's search of full manuscripts (links only).
    "shared/midrash_mss.py",
    # The website's drawings of its tools, and Material's outlined icons: both apps draw them.
    "shared/tool_drawings.py",
    "shared/material_icons.py",
    # What's New as places to see, in both apps: the rules and the stops.
    "shared/whats_new_tour.py",
    "shared/whats_new_stops.py",
    "shared/whats_new_gains.py",
    "shared/new_controls.py",
]

# Compound statement types whose bodies run at import time
# (we DO descend into these to catch guarded back-edges like
# try: from genizah_core import X / if cond: import genizah_core)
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


def _has_module_level_genizah_core_import(source: str) -> list[int]:
    """Return line numbers of module-level (import-time) genizah_core imports.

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
                if stmt.module == "genizah_core" or (
                    stmt.module is not None and stmt.module.startswith("genizah_core.")
                ):
                    violations.append(stmt.lineno)
            elif isinstance(stmt, ast.Import):
                for alias in stmt.names:
                    if alias.name == "genizah_core" or alias.name.startswith(
                        "genizah_core."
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


@pytest.mark.parametrize("rel_path", EXTRACTED_MODULES)
def test_no_module_level_genizah_core_import(rel_path):
    """Strict: extracted shared/ module must not import genizah_core at module level.

    Modules that are pre-registered in EXTRACTED_MODULES but not yet created
    (e.g., entries registered before their module lands) are
    skipped with a descriptive message.  Once the file exists, the test
    automatically becomes enforcing with no code change needed.
    """
    path = REPO_ROOT / rel_path
    if not path.exists():
        pytest.skip(
            f"{rel_path} not yet created (pre-registered); "
            "this test will become enforcing automatically once the file exists."
        )
    source = path.read_text(encoding="utf-8")
    violations = _has_module_level_genizah_core_import(source)
    assert not violations, (
        f"{rel_path} imports genizah_core at module level on lines {violations}. "
        "Violation: extracted shared/ modules must be import-cycle-free. "
        "Use lazy imports inside method bodies if genizah_core symbols are needed, "
        "or retarget to the shared/ module that owns the symbol."
    )


def test_config_identity():
    """genizah_core.Config is the same class object as shared.config.Config."""
    import shared.config
    import genizah_core

    assert shared.config.Config is genizah_core.Config, (
        "genizah_core.Config is not the same object as shared.config.Config. "
        "The re-export shim in genizah_core.py must be: "
        "from shared.config import Config  # noqa: F401"
    )


def test_config_paths_resolve_to_repo_root():
    """Config.BASE_DIR / FILE_V8 / LIBRARIES_CSV resolve to repo root.

    In shared/config.py the non-frozen else-branch MUST use
    dirname(dirname(abspath(__file__))) (climb shared/ -> repo root).
    A verbatim copy would have dirname(abspath(__file__)) pointing at
    shared/ instead, silently breaking FILE_V8/LIBRARIES_CSV paths.
    """
    import shared.config as c

    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(c.__file__)))
    assert c.Config.BASE_DIR == repo_root, (
        f"Config.BASE_DIR={c.Config.BASE_DIR!r} does not equal repo_root={repo_root!r}. "
        "Check the non-frozen else-branch in shared/config.py — it must use "
        "os.path.dirname(os.path.dirname(os.path.abspath(__file__)))"
    )
    assert c.Config.FILE_V8 == os.path.join(repo_root, "Transcriptions.txt"), (
        f"Config.FILE_V8={c.Config.FILE_V8!r} does not resolve to repo_root/Transcriptions.txt"
    )
    assert c.Config.LIBRARIES_CSV == os.path.join(repo_root, "libraries.csv"), (
        f"Config.LIBRARIES_CSV={c.Config.LIBRARIES_CSV!r} does not resolve to repo_root/libraries.csv"
    )


def test_guard_catches_top_level_guarded_import():
    """Guard catches a top-level try:-guarded back-edge import.

    A module-level try: from genizah_core import X is an import-time
    back-edge and MUST be flagged, even though it is nested inside a try block.
    """
    source = (
        "import os\n"
        "try:\n"
        "    from genizah_core import Config\n"
        "except ImportError:\n"
        "    Config = None\n"
    )
    violations = _has_module_level_genizah_core_import(source)
    assert violations, (
        "Guard did not catch a module-level try:-guarded 'from genizah_core import Config'. "
        "The scope-aware traversal must descend into ast.Try bodies."
    )


def test_guard_ignores_lazy_function_body_import():
    """Guard does NOT flag a lazy import inside a function body.

    Function-body imports are evaluated lazily at call time, not at import
    time. These are intentional patterns (e.g., shared/local_indexer.py)
    and must not be flagged.
    """
    source = (
        "import os\n"
        "\n"
        "def f():\n"
        "    from genizah_core import Config\n"
        "    return Config\n"
    )
    violations = _has_module_level_genizah_core_import(source)
    assert violations == [], (
        f"Guard incorrectly flagged a function-body lazy import: lines {violations}. "
        "FunctionDef bodies must be excluded from the import-time traversal."
    )


# ---------------------------------------------------------------------------
# browse_map_utils
# ---------------------------------------------------------------------------

def test_browse_map_utils_identity():
    """genizah_core.normalize_shelfmark is the same object as shared.browse_map_utils.normalize_shelfmark."""
    import shared.browse_map_utils
    import genizah_core

    assert shared.browse_map_utils.normalize_shelfmark is genizah_core.normalize_shelfmark, (
        "genizah_core.normalize_shelfmark is not the same object as "
        "shared.browse_map_utils.normalize_shelfmark. "
        "The re-export shim must be: from shared.browse_map_utils import normalize_shelfmark  # noqa: F401"
    )
    assert shared.browse_map_utils.natural_sort_key is genizah_core.natural_sort_key, (
        "genizah_core.natural_sort_key is not the same object as shared.browse_map_utils.natural_sort_key."
    )
    assert shared.browse_map_utils.get_library_display is genizah_core.get_library_display, (
        "genizah_core.get_library_display is not the same object as shared.browse_map_utils.get_library_display."
    )
    assert shared.browse_map_utils.LIBRARY_CODES is genizah_core.LIBRARY_CODES, (
        "genizah_core.LIBRARY_CODES is not the same object as shared.browse_map_utils.LIBRARY_CODES."
    )
    assert shared.browse_map_utils.dedupe_browse_map is genizah_core.dedupe_browse_map, (
        "genizah_core.dedupe_browse_map is not the same object as shared.browse_map_utils.dedupe_browse_map."
    )


def test_browse_map_utils_standalone_import():
    """Smoke test: shared.browse_map_utils can be imported and has the key symbols."""
    import shared.browse_map_utils
    assert hasattr(shared.browse_map_utils, 'normalize_shelfmark')
    assert hasattr(shared.browse_map_utils, 'natural_sort_key')
    assert hasattr(shared.browse_map_utils, 'LIBRARY_CODES')
    assert hasattr(shared.browse_map_utils, 'get_library_display')
    assert hasattr(shared.browse_map_utils, 'dedupe_browse_map')


# ---------------------------------------------------------------------------
# text_normalize
# ---------------------------------------------------------------------------

def test_text_normalize_identity():
    """genizah_core.strip_nikud and strip_search_diacritics are the same objects."""
    import shared.text_normalize
    import genizah_core

    assert shared.text_normalize.strip_nikud is genizah_core.strip_nikud, (
        "genizah_core.strip_nikud is not the same object as shared.text_normalize.strip_nikud. "
        "The re-export shim must be: from shared.text_normalize import strip_nikud  # noqa: F401"
    )
    assert shared.text_normalize.strip_search_diacritics is genizah_core.strip_search_diacritics, (
        "genizah_core.strip_search_diacritics is not the same object as "
        "shared.text_normalize.strip_search_diacritics."
    )
    assert shared.text_normalize.NIKUD_PATTERN is genizah_core.NIKUD_PATTERN, (
        "genizah_core.NIKUD_PATTERN is not the same object as shared.text_normalize.NIKUD_PATTERN."
    )
    assert shared.text_normalize.COMBINING_DIACRITICALS_PATTERN is genizah_core.COMBINING_DIACRITICALS_PATTERN, (
        "genizah_core.COMBINING_DIACRITICALS_PATTERN is not the same object as "
        "shared.text_normalize.COMBINING_DIACRITICALS_PATTERN."
    )


def test_text_normalize_standalone_import():
    """Smoke test: shared.text_normalize can be imported and has the key symbols."""
    import shared.text_normalize
    assert hasattr(shared.text_normalize, 'strip_nikud')
    assert hasattr(shared.text_normalize, 'strip_search_diacritics')
    assert hasattr(shared.text_normalize, 'NIKUD_PATTERN')
    assert hasattr(shared.text_normalize, 'COMBINING_DIACRITICALS_PATTERN')


# ---------------------------------------------------------------------------
# variants
# ---------------------------------------------------------------------------

def test_variants_identity():
    """genizah_core.VariantManager is the same class object as shared.variants.VariantManager."""
    import shared.variants
    import genizah_core

    assert shared.variants.VariantManager is genizah_core.VariantManager, (
        "genizah_core.VariantManager is not the same object as shared.variants.VariantManager. "
        "The re-export shim must be: from shared.variants import VariantManager  # noqa: F401"
    )


def test_variants_standalone_import():
    """Smoke test: shared.variants can be imported and VariantManager instantiates."""
    import shared.variants
    assert hasattr(shared.variants, 'VariantManager')
    # Smoke: instantiate with no settings, call get_variants
    vm = shared.variants.VariantManager(settings=None)
    variants = vm.get_variants("test", "variants")
    assert isinstance(variants, list)
    assert "test" in variants


# ---------------------------------------------------------------------------
# responsa
# ---------------------------------------------------------------------------

def test_responsa_identity():
    """key responsa symbols are the same objects via genizah_core shim."""
    import shared.responsa
    import genizah_core

    assert shared.responsa.ResponsaComponent is genizah_core.ResponsaComponent, (
        "genizah_core.ResponsaComponent is not the same object as "
        "shared.responsa.ResponsaComponent."
    )
    assert shared.responsa.parse_responsa_query is genizah_core.parse_responsa_query, (
        "genizah_core.parse_responsa_query is not the same object as "
        "shared.responsa.parse_responsa_query."
    )
    assert shared.responsa._apply_explosion_guard is genizah_core._apply_explosion_guard, (
        "genizah_core._apply_explosion_guard is not the same object as "
        "shared.responsa._apply_explosion_guard."
    )
    assert shared.responsa._count_expanded_terms is genizah_core._count_expanded_terms, (
        "genizah_core._count_expanded_terms is not the same object as "
        "shared.responsa._count_expanded_terms."
    )
    assert shared.responsa.GRAMMATICAL_PREFIXES is genizah_core.GRAMMATICAL_PREFIXES, (
        "genizah_core.GRAMMATICAL_PREFIXES is not the same object as "
        "shared.responsa.GRAMMATICAL_PREFIXES."
    )


def test_responsa_standalone_import():
    """Smoke test: shared.responsa can be imported and parse_responsa_query works."""
    import shared.responsa
    assert hasattr(shared.responsa, 'ResponsaComponent')
    assert hasattr(shared.responsa, 'parse_responsa_query')
    assert hasattr(shared.responsa, '_apply_explosion_guard')
    assert hasattr(shared.responsa, 'GRAMMATICAL_PREFIXES')
    assert hasattr(shared.responsa, 'GRAMMATICAL_SUFFIXES')
    assert hasattr(shared.responsa, '_SOFIT_TO_NORMAL')
    assert hasattr(shared.responsa, 'LineGroup')
    assert hasattr(shared.responsa, '_parse_line_break_query')
    # Smoke: parse a simple query
    result = shared.responsa.parse_responsa_query("word1 word2")
    assert isinstance(result, list)
    assert len(result) == 2


# ---------------------------------------------------------------------------
# codicological
# ---------------------------------------------------------------------------

def test_codicological_identity():
    """genizah_core.CodicologicalManager is the same class as shared.codicological.CodicologicalManager."""
    import shared.codicological
    import genizah_core

    assert shared.codicological.CodicologicalManager is genizah_core.CodicologicalManager, (
        "genizah_core.CodicologicalManager is not the same object as "
        "shared.codicological.CodicologicalManager."
    )


def test_codicological_standalone_import():
    """Smoke test: shared.codicological can be imported and CodicologicalManager instantiates."""
    import shared.codicological
    assert hasattr(shared.codicological, 'CodicologicalManager')
    # Smoke: instantiate with no arguments
    mgr = shared.codicological.CodicologicalManager()
    assert mgr is not None


# ---------------------------------------------------------------------------
# joins_manager
# ---------------------------------------------------------------------------

def test_joins_manager_identity():
    """genizah_core.JoinsManager is the same class as shared.joins_manager.JoinsManager."""
    import shared.joins_manager
    import genizah_core

    assert shared.joins_manager.JoinsManager is genizah_core.JoinsManager, (
        "genizah_core.JoinsManager is not the same object as "
        "shared.joins_manager.JoinsManager."
    )


def test_joins_manager_standalone_import():
    """Smoke test: shared.joins_manager can be imported and JoinsManager has JOINS_FILE."""
    import shared.joins_manager
    assert hasattr(shared.joins_manager, 'JoinsManager')
    # Smoke: JOINS_FILE class attribute is set (Config must be importable)
    assert hasattr(shared.joins_manager.JoinsManager, 'JOINS_FILE')
    assert 'joins_cache.pkl' in shared.joins_manager.JoinsManager.JOINS_FILE


# ---------------------------------------------------------------------------
# lists_manager
# ---------------------------------------------------------------------------

def test_lists_manager_identity():
    """genizah_core.ListsManager is the same class as shared.lists_manager.ListsManager."""
    import shared.lists_manager
    import genizah_core

    assert shared.lists_manager.ListsManager is genizah_core.ListsManager, (
        "genizah_core.ListsManager is not the same object as "
        "shared.lists_manager.ListsManager."
    )


def test_lists_manager_standalone_import():
    """Smoke test: shared.lists_manager can be imported and ListsManager instantiates."""
    import shared.lists_manager
    assert hasattr(shared.lists_manager, 'ListsManager')
    # Smoke: _tr helper is present (replacing tr() calls in methods)
    assert hasattr(shared.lists_manager, '_tr')
    # Smoke: instantiate with no arguments
    mgr = shared.lists_manager.ListsManager()
    assert mgr is not None


# ---------------------------------------------------------------------------
# metadata_manager
# ---------------------------------------------------------------------------

def test_metadata_manager_identity():
    """genizah_core.MetadataManager is the same class as shared.metadata_manager.MetadataManager."""
    import shared.metadata_manager
    import genizah_core

    assert shared.metadata_manager.MetadataManager is genizah_core.MetadataManager, (
        "genizah_core.MetadataManager is not the same object as "
        "shared.metadata_manager.MetadataManager. "
        "The re-export shim must be: from shared.metadata_manager import MetadataManager  # noqa: F401"
    )
    assert shared.metadata_manager._BoundedLRUCache is genizah_core._BoundedLRUCache, (
        "genizah_core._BoundedLRUCache is not the same object as "
        "shared.metadata_manager._BoundedLRUCache."
    )
    assert shared.metadata_manager.MARC_FUTURE_TIMEOUT is genizah_core.MARC_FUTURE_TIMEOUT, (
        "genizah_core.MARC_FUTURE_TIMEOUT is not the same object as "
        "shared.metadata_manager.MARC_FUTURE_TIMEOUT."
    )
    assert shared.metadata_manager._NLI_CACHE_MAX_ENTRIES is genizah_core._NLI_CACHE_MAX_ENTRIES, (
        "genizah_core._NLI_CACHE_MAX_ENTRIES is not the same object as "
        "shared.metadata_manager._NLI_CACHE_MAX_ENTRIES."
    )


def test_metadata_manager_standalone_import():
    """Smoke test: shared.metadata_manager can be imported and MetadataManager has expected API."""
    import shared.metadata_manager
    assert hasattr(shared.metadata_manager, 'MetadataManager')
    assert hasattr(shared.metadata_manager, '_BoundedLRUCache')
    assert hasattr(shared.metadata_manager, '_NLI_CACHE_MAX_ENTRIES')
    assert hasattr(shared.metadata_manager, 'MARC_FUTURE_TIMEOUT')
    assert hasattr(shared.metadata_manager, 'NLI_IIIF_FUTURE_TIMEOUT')
    assert hasattr(shared.metadata_manager, 'EXTERNAL_IIIF_HTTP_TIMEOUT')
    # Smoke: _BoundedLRUCache can be instantiated and basic dict-like ops work
    cache = shared.metadata_manager._BoundedLRUCache(maxsize=5)
    cache['key1'] = 'val1'
    assert 'key1' in cache
    assert cache['key1'] == 'val1'
    assert len(cache) == 1


# ---------------------------------------------------------------------------
# indexer
# ---------------------------------------------------------------------------

def test_indexer_identity():
    """genizah_core.Indexer is the same class as shared.indexer.Indexer."""
    import shared.indexer
    import genizah_core

    assert shared.indexer.Indexer is genizah_core.Indexer, (
        "genizah_core.Indexer is not the same object as shared.indexer.Indexer. "
        "The re-export shim must be: from shared.indexer import Indexer  # noqa: F401"
    )


def test_indexer_standalone_import():
    """Smoke test: shared.indexer imports and Indexer instantiates with a mock meta_mgr."""
    import shared.indexer
    assert hasattr(shared.indexer, 'Indexer')

    class _FakeMM:
        pass

    idx = shared.indexer.Indexer(_FakeMM())
    assert idx.meta_mgr is not None


# ---------------------------------------------------------------------------
# lab_settings
# ---------------------------------------------------------------------------

def test_lab_settings_identity():
    """genizah_core.LabSettings is the same class object as shared.lab_settings.LabSettings."""
    import shared.lab_settings
    import genizah_core

    assert shared.lab_settings.LabSettings is genizah_core.LabSettings, (
        "genizah_core.LabSettings is not the same object as shared.lab_settings.LabSettings. "
        "The re-export shim must be: from shared.lab_settings import LabSettings  # noqa: F401"
    )


def test_lab_settings_standalone_import():
    """Smoke test: shared.lab_settings can be imported and LabSettings instantiates with candidate_limit."""
    import shared.lab_settings
    assert hasattr(shared.lab_settings, 'LabSettings')
    # Smoke: instantiate (loads config or uses defaults)
    settings = shared.lab_settings.LabSettings()
    assert hasattr(settings, 'candidate_limit'), (
        "LabSettings instance is missing 'candidate_limit' attribute"
    )


# ---------------------------------------------------------------------------
# lab_engine
# ---------------------------------------------------------------------------

def test_lab_engine_identity():
    """genizah_core.LabEngine is the same class object as shared.lab_engine.LabEngine."""
    import shared.lab_engine
    import genizah_core

    assert shared.lab_engine.LabEngine is genizah_core.LabEngine, (
        "genizah_core.LabEngine is not the same object as shared.lab_engine.LabEngine. "
        "The re-export shim must be: from shared.lab_engine import LabEngine  # noqa: F401"
    )


def test_lab_engine_standalone_import():
    """Smoke test: shared.lab_engine can be imported, LabEngine instantiates with mocked
    meta_mgr/var_mgr, and the LOCAL-LAB mirror attrs are present."""
    import shared.lab_engine
    from unittest.mock import MagicMock, patch
    assert hasattr(shared.lab_engine, 'LabEngine')

    # Construct LabEngine with mocked dependencies (no real Tantivy index needed).
    with patch.object(shared.lab_engine.LabEngine, '_reload_lab_index'), \
         patch.object(shared.lab_engine.LabEngine, 'reload_local_lab_index'):
        engine = shared.lab_engine.LabEngine(MagicMock(), MagicMock())

    # The LOCAL-LAB mirror attrs must be present
    assert hasattr(engine, 'local_lab_searcher'), (
        "LabEngine must have local_lab_searcher attr"
    )
    assert hasattr(engine, '_local_lab_index'), (
        "LabEngine must have _local_lab_index attr"
    )
    assert hasattr(engine, '_lab_local_meta'), (
        "LabEngine must have _lab_local_meta attr"
    )
    assert hasattr(engine, 'local_lab_searcher_stale'), (
        "LabEngine must have local_lab_searcher_stale attr"
    )
    # Class attribute sanity
    assert shared.lab_engine.LabEngine.LAB_FINGERPRINT_FIELD == "fingerprint", (
        "LabEngine.LAB_FINGERPRINT_FIELD must equal 'fingerprint'"
    )


# ---------------------------------------------------------------------------
# search_engine
# ---------------------------------------------------------------------------

def test_search_engine_identity():
    """genizah_core.SearchEngine is the same class object as shared.search_engine.SearchEngine."""
    import shared.search_engine
    import genizah_core

    assert shared.search_engine.SearchEngine is genizah_core.SearchEngine, (
        "genizah_core.SearchEngine is not the same object as shared.search_engine.SearchEngine. "
        "The re-export shim must be: from shared.search_engine import SearchEngine  # noqa: F401"
    )


def test_search_engine_standalone_import():
    """Smoke test: shared.search_engine can be imported without genizah_core at module level,
    SearchEngine class is present, and key class-level attrs (Hazard A+C) are intact."""
    import shared.search_engine
    assert hasattr(shared.search_engine, 'SearchEngine'), (
        "shared.search_engine must export SearchEngine"
    )
    # Hazard A: class-level BrowseMap cache attrs
    assert hasattr(shared.search_engine.SearchEngine, '_shared_browse_map'), (
        "Hazard A: SearchEngine must have class-level _shared_browse_map"
    )
    assert hasattr(shared.search_engine.SearchEngine, '_browse_map_lock'), (
        "Hazard A: SearchEngine must have class-level _browse_map_lock"
    )
    # Hazard C: _LAST_RESPONSA_DOWNGRADE thread-local channel must be in module
    assert hasattr(shared.search_engine, '_LAST_RESPONSA_DOWNGRADE'), (
        "Hazard C: _LAST_RESPONSA_DOWNGRADE thread-local must be in shared.search_engine"
    )
    # Pre-cluster names present
    assert hasattr(shared.search_engine, 'RRF_K'), "RRF_K must be in shared.search_engine"
    assert shared.search_engine.RRF_K == 60, "RRF_K must equal 60"
    assert hasattr(shared.search_engine, '_count_unique_chunks'), (
        "_count_unique_chunks must be in shared.search_engine"
    )
    assert hasattr(shared.search_engine, '_ChunkPlan'), "_ChunkPlan must be in shared.search_engine"
    assert hasattr(shared.search_engine, '_LabChunkPlan'), "_LabChunkPlan must be in shared.search_engine"


# ---------------------------------------------------------------------------
# Registry completeness (repo-structure)
#
# EXTRACTED_MODULES is a hand-maintained list, and a list protects only the modules somebody remembered to
# add: five desktop/ files (the passage_* trio and widgets/) and 77 shared/ files had no guard
# until this test existed. Every tracked *.py under shared/ must be registered; a new file fails
# here until it is, and a registered file with a real module-level back-edge fails the
# per-module test above -- never silently.
# ---------------------------------------------------------------------------

def _tracked_python_files(prefix: str) -> set[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z", prefix], cwd=REPO_ROOT, capture_output=True, check=True,
    ).stdout.decode("utf-8", "surrogateescape")
    return {p for p in out.split("\0") if p.endswith(".py")}


def test_registry_covers_every_tracked_module():
    missing = sorted(_tracked_python_files("shared") - set(EXTRACTED_MODULES))
    assert not missing, (
        f"{missing} are tracked under shared/ but not registered in EXTRACTED_MODULES; add them so the "
        "back-edge guard covers them (a real back-edge then fails the per-module test, not this one)."
    )


def test_registry_has_no_stale_entries():
    """A registered path that git does not track is a leftover (or a pre-registration that never
    happened); the per-module test would skip it forever."""
    stale = sorted(set(EXTRACTED_MODULES) - _tracked_python_files("shared"))
    assert not stale, f"{stale} are registered in EXTRACTED_MODULES but not tracked under shared/"
