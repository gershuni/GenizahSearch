# -*- coding: utf-8 -*-
"""While passage matching is selected, the GUI
must disable chunk_size/mode_select/freq_threshold (in addition to the
pre-existing boundary_mode disable) -- web/search_api.py rejects a
non-default value of any of them with 400 'passage_option_unsupported' when
method='passage', so the UI must never be able to send one.

Source-text assertion, not a live NiceGUI render test: this repo has no
render-smoke harness for web/pages/parallels.py (create_parallels_page is
never imported by any existing test -- confirmed by grep before writing
this file), and building one from scratch is out of scope for this fix.
This mirrors the project's existing "source_text_assertions_pin_
misspellings" pattern (e.g. tests/test_discovery_flag.py's substring checks
against web/main.py's source) -- a lighter-weight but real guard against a
regression in the handler's own code, extracted and inspected at the AST
level rather than by import (create_parallels_page has heavy NiceGUI/page
side effects unsuited to a unit import).
"""
from __future__ import annotations

import ast

import pytest
import os
import re

PARALLELS_PAGE_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    'web', 'pages', 'parallels.py',
)


def _read_source() -> str:
    with open(PARALLELS_PAGE_PATH, encoding='utf-8') as fh:
        return fh.read()


def _on_passage_mode_change_source() -> str:
    """Extract on_passage_mode_change's own source text via the AST (not a
    regex over lines), so nested defs/indentation changes elsewhere in the
    file cannot silently widen or narrow what this test inspects."""
    tree = ast.parse(_read_source())
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == 'on_passage_mode_change':
            return ast.get_source_segment(_read_source(), node) or ''
    raise AssertionError('on_passage_mode_change not found in web/pages/parallels.py')


def test_on_passage_mode_change_exists_exactly_once():
    tree = ast.parse(_read_source())
    matches = [
        node for node in ast.walk(tree)
        if isinstance(node, ast.FunctionDef) and node.name == 'on_passage_mode_change'
    ]
    assert len(matches) == 1, 'expected exactly one on_passage_mode_change definition'


def test_passage_mode_forces_and_disables_chunk_size():
    src = _on_passage_mode_change_source()
    assert re.search(r"chunk_size\.value\s*=\s*5\b", src), (
        "on_passage_mode_change must force chunk_size to the API default (5) "
        "-- web/search_api.py rejects any other value for method='passage'")
    assert 'chunk_size.disable()' in src, (
        'chunk_size must be disabled while passage mode is selected')
    assert 'chunk_size.enable()' in src, (
        'chunk_size must be re-enabled when passage mode is deselected')


def test_passage_mode_forces_and_disables_mode_select():
    src = _on_passage_mode_change_source()
    assert re.search(r"mode_select\.value\s*=\s*'exact'", src), (
        "on_passage_mode_change must force mode_select to the API default "
        "('exact') -- web/search_api.py rejects any other value for "
        "method='passage'")
    assert 'mode_select.disable()' in src, (
        'mode_select must be disabled while passage mode is selected')
    assert 'mode_select.enable()' in src, (
        'mode_select must be re-enabled when passage mode is deselected')
    # Forcing mode_select back to 'exact' must also hide the variant-only
    # controls if 'variants' was previously selected -- on_mode_change is
    # the SAME handler mode_select's own change event calls (a programmatic
    # .value assignment does not fire NiceGUI's update:model-value event,
    # so it must be invoked explicitly; the same lesson boundary_mode /
    # passage_mode's own mutual-exclusivity handling already applies).
    assert 'on_mode_change()' in src, (
        'forcing mode_select to exact must also call on_mode_change() to '
        'hide variant_controls_col if it was showing')


def test_passage_mode_forces_and_disables_freq_threshold():
    src = _on_passage_mode_change_source()
    assert re.search(r"freq_threshold\.value\s*=\s*50\b", src), (
        "on_passage_mode_change must force freq_threshold to the page's "
        "default (50) -- passage has no per-chunk frequency signal at all")
    assert 'freq_threshold.disable()' in src, (
        'freq_threshold must be disabled while passage mode is selected')
    assert 'freq_threshold.enable()' in src, (
        'freq_threshold must be re-enabled when passage mode is deselected')


def test_passage_mode_forces_and_disables_min_chunks():
    """'Min. chunk matches' counts
    CHUNKS, which letter-level search does not have -- and the value DOES
    reach the passage searcher (as an n_spans floor, where one long
    continuous match is a single span), so any min>1 would silently drop
    exactly the strongest witnesses. Force the no-op value and disable."""
    src = _on_passage_mode_change_source()
    assert re.search(r"min_chunks_input\.value\s*=\s*1\b", src), (
        "on_passage_mode_change must force min_chunks to 1 -- the passage "
        "searcher applies it as an n_spans floor, and one long continuous "
        "match is a SINGLE span")
    assert 'min_chunks_input.disable()' in src, (
        'min_chunks_input must be disabled while letter-level is selected')
    assert 'min_chunks_input.enable()' in src, (
        'min_chunks_input must be re-enabled when chunk search is selected')


def test_passage_mode_still_forces_and_disables_boundary_mode():
    """Regression guard for the PRE-EXISTING fix (adversarial review finding
    #2) that finding #13(c) sits alongside -- must not have been lost in the
    same edit."""
    src = _on_passage_mode_change_source()
    assert re.search(r"boundary_mode\.value\s*=\s*'full'", src)
    assert 'boundary_mode.disable()' in src
    assert 'boundary_mode.enable()' in src


def test_disable_calls_are_inside_the_passage_mode_true_branch():
    """The disable() calls must be gated on `if passage_mode.value:`, not
    unconditional -- an unconditional disable would lock these controls
    even when passage mode is off."""
    src = _on_passage_mode_change_source()
    lines = src.splitlines()
    if_true_idx = next(
        i for i, ln in enumerate(lines) if re.search(r'if _letter_level_selected\(\)\s*:', ln)
    )
    else_idx = next(i for i, ln in enumerate(lines) if ln.strip() == 'else:')
    assert if_true_idx < else_idx, 'expected an if _letter_level_selected(): ... else: shape'
    true_branch = '\n'.join(lines[if_true_idx:else_idx])
    false_branch = '\n'.join(lines[else_idx:])
    for widget in ('chunk_size', 'mode_select', 'freq_threshold',
                   'boundary_mode', 'min_chunks_input'):
        assert f'{widget}.disable()' in true_branch, (
            f'{widget}.disable() must be inside the passage_mode.value branch')
        assert f'{widget}.enable()' in false_branch, (
            f'{widget}.enable() must be inside the else (not-selected) branch')


# ---------------------------------------------------------------------------
# The page must route passage searches through
# the shared execution budget (run_passage_search), never NiceGUI's
# generic, unbounded run.io_bound.
# ---------------------------------------------------------------------------

def test_page_imports_run_passage_search_from_search_api():
    src = _read_source()
    assert 'from web.research_jobs import ResearchJobError, run_research_call' in src


def test_passage_branch_calls_run_passage_search_not_io_bound():
    """The passage dispatch must go through run_passage_search (which
    itself routes through the shared semaphore + dedicated executor +
    timeout), never NiceGUI's generic run.io_bound -- the actual bug this
    finding fixes."""
    tree = ast.parse(_read_source())
    execute_parallels = next(
        node for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == 'execute_parallels'
    )
    src = ast.get_source_segment(_read_source(), execute_parallels) or ''

    # Split on the captured_passage_mode dispatch branch.
    branch_idx = src.index('if captured_passage_mode:')
    passage_branch_and_after = src[branch_idx:]
    else_idx = passage_branch_and_after.index('\n        else:')
    passage_branch = passage_branch_and_after[:else_idx]
    chunk_lab_branch = passage_branch_and_after[else_idx:]

    assert 'run_research_call(' in passage_branch
    # 'run.io_bound' alone would also match this branch's own explanatory
    # comment (which names it to say why it is NOT used) -- check for an
    # actual CALL (the opening paren) instead of the bare substring.
    assert 'run.io_bound(' not in passage_branch, (
        'the passage_mode branch must NOT dispatch through run.io_bound -- '
        'that bypasses the shared semaphore/executor/timeout entirely')
    # The lab/chunk branch is UNCHANGED by this finding -- still run.io_bound.
    assert 'run_research_call(run_search)' in chunk_lab_branch


def test_passage_branch_handles_busy_and_timeout_with_translated_messages():
    """The page needs 'a translated busy/
    timeout message in the UI' -- not a bare exception, and not English-only
    (tr() is this codebase's i18n mechanism, used throughout this page)."""
    tree = ast.parse(_read_source())
    execute_parallels = next(
        node for node in ast.walk(tree)
        if isinstance(node, ast.AsyncFunctionDef) and node.name == 'execute_parallels'
    )
    src = ast.get_source_segment(_read_source(), execute_parallels) or ''
    branch_idx = src.index('if captured_passage_mode:')
    else_idx = src.index('\n        else:', branch_idx)
    passage_branch = src[branch_idx:else_idx]

    assert 'passage_search_busy' in passage_branch
    assert 'core_timeout' in passage_branch
    # Every ui.notify string literal in this branch must be wrapped in tr().
    notify_calls = re.findall(r"ui\.notify\(\s*(tr\(|[\"'])", passage_branch)
    assert notify_calls, 'expected at least one ui.notify call in the passage branch'
    assert all(call == 'tr(' for call in notify_calls), (
        f'every ui.notify message in the passage branch must go through '
        f'tr() -- found raw-string call(s): {notify_calls}')


# ---------------------------------------------------------------------------
# The page must surface passage truncation, and every
# passage-UI string must actually be translated.
# ---------------------------------------------------------------------------

def test_page_notifies_on_a_truncated_passage_search():
    """The API path warns (`passage_results_truncated`); this direct page
    path was the one product caller still discarding `query_report`, so a
    GUI user could mistake capped results for exhaustive ones. Source-text
    assertion, same style as the run_passage_search gate above."""
    src = _read_source()
    assert "result_data.get('query_report')" in src, (
        'the page never reads query_report -- truncation is invisible to '
        'GUI users while the API path warns'
    )
    idx = src.index("result_data.get('query_report')")
    # 1,600 chars: the block carries a long WHY comment (the Dror
    # Yikra false-alarm measurement) between the read and the notify.
    after = src[idx:idx + 1600]
    assert "candidates_truncated" in after and "verify_truncated" in after
    assert 'ui.notify(' in after, 'reading the report without telling anyone'


def test_every_passage_ui_string_has_a_hebrew_translation():
    """The passage strings once shipped untranslated -- Hebrew users got
    English notifies. Pin every passage tr()
    string on the page to a real Hebrew entry so the leak class cannot
    recur silently."""
    import re as _re

    from shared.genizah_translations import TRANSLATIONS

    src = _read_source()
    # Every tr('...') literal mentioning passage, with implicit-concat parts
    # joined the way Python joins them.
    calls = _re.findall(
        r"tr\(\s*((?:'[^']*'\s*)+)\)", src)
    passage_strings = set()
    for parts in calls:
        joined = ''.join(_re.findall(r"'([^']*)'", parts))
        if 'assage' in joined or 'etter-level' in joined:  # passage / Letter-level
            passage_strings.add(joined)
    assert passage_strings, 'the extractor matched nothing -- vacuous gate'
    missing = sorted(s for s in passage_strings if s not in TRANSLATIONS)
    assert not missing, (
        'passage UI strings with no Hebrew translation (Hebrew users get '
        'English): ' + repr(missing)
    )


def test_the_truncation_string_used_matches_its_translation_key():
    """The notify builds its string by implicit concatenation; a one-space
    drift between the source and the translations key silently reverts
    Hebrew users to English. Pin the exact joined string."""
    from shared.genizah_translations import TRANSLATIONS

    key = ('Letter-level search checked the {n} best-evidenced '
           'candidates of {m}.')
    assert key in TRANSLATIONS, 'the exact notify string must be a key'
    # And the Hebrew side must keep both placeholders, or .format() on the
    # translated string drops the numbers for Hebrew users only.
    assert '{n}' in TRANSLATIONS[key] and '{m}' in TRANSLATIONS[key]


# ---------------------------------------------------------------------------
# Letter-level search is the DEFAULT method.
# ---------------------------------------------------------------------------

def test_letter_level_is_the_default_method():
    """The radio must default to 'passage' (letter-level), with chunk as the
    explicit alternative -- and fall back to 'chunk' only when the index is
    unavailable. Source-text pins, same style as the rest of this file."""
    src = _read_source()
    assert 'method_radio = ui.radio(' in src
    idx = src.index('method_radio = ui.radio(')
    creation = src[idx:idx + 400]
    assert "value='passage'" in creation, 'letter-level must be pre-selected'
    assert "method_radio.value = 'chunk'" in src, (
        'the unavailable-index fallback must pin the value to chunk'
    )


def test_the_default_selection_state_is_applied_on_load():
    """Letter-level is pre-selected, so the chunk controls must START
    disabled -- the handler has to run once at build time, not wait for the
    first user toggle.

    And the call must sit AFTER every widget the handler closes over: the
    first version invoked it right after the handler definition, and the
    whole page died with NameError at build time
    because mode_select/chunk_size/freq_threshold are created
    BELOW the selector block. Source-order is exactly what this pins.
    """
    src = _read_source()
    init_at = src.rindex('on_passage_mode_change()')
    for widget in ("mode_select = ui.select",
                   "chunk_size = ui.slider",
                   "freq_threshold = ui.slider",
                   "min_chunks_input = ui.number"):
        assert widget in src, f'anchor {widget!r} vanished -- rewrite this pin'
        assert src.index(widget) < init_at, (
            f'the build-time on_passage_mode_change() call precedes '
            f'{widget!r}; the handler will NameError during page build'
        )


# ---------------------------------------------------------------------------
# Width-ladder terminology and tooltip
# scope. The 'assage'/'etter-level' i18n gate above cannot see the width
# labels (none contain either substring), so they get their own pins.
# ---------------------------------------------------------------------------

def _passage_width_creation_slice() -> str:
    src = _read_source()
    idx = src.index('passage_width = ui.select(')
    # The letter-level controls now live in the Options pane,
    # so the slice ends at the first chunk-side
    # control that follows them rather than at the old method-row marker.
    end = src.index('mode_select = ui.select(', idx)
    return src[idx:end]


def test_width_ladder_has_no_rung_above_widest():
    """A rung called widest cannot have a wider one above
    it. The 1.8 preset's label must not claim to be the extreme while
    the 2.0 option sits above it."""
    slice_ = _passage_width_creation_slice()
    assert "tr('Very wide')" in slice_, (
        'the widest-40 preset label must be Very wide')
    assert 'Widest' not in slice_, (
        "a 'Widest' label with a 'Maximal' rung above it is a contradiction")
    assert "tr('Maximal (may add noise)')" in slice_


def test_every_width_control_string_has_a_hebrew_translation():
    from shared.genizah_translations import TRANSLATIONS

    slice_ = _passage_width_creation_slice()
    calls = re.findall(r"tr\(\s*((?:'[^']*'\s*)+)\)", slice_)
    strings = []
    for parts in calls:
        strings.append(''.join(re.findall(r"'([^']*)'", parts)))
    # 5 ladder labels + the select's own label + the width tooltip.
    assert len(strings) >= 7, f'extractor matched too little: {strings}'
    missing = sorted(s for s in strings if s not in TRANSLATIONS)
    assert not missing, (
        'width-control strings with no Hebrew translation: ' + repr(missing))


def test_the_tooltip_does_not_scope_to_the_genizah_corpus():
    """The website is Genizah-only everywhere, so the scope
    note is noise. (Desktop, which really has local/all corpus scopes, gets
    its own scoped wording with the 146B method selector.)"""
    assert 'Genizah corpus only' not in _read_source()


# ---------------------------------------------------------------------------
# The search fingerprint IS the identity the
# export preserve/recover logic trusts across reloads and tabs. Every input
# that changes the returned buckets must be hashed, canonicalized -- one
# omitted input means two tabs differing only in it share a fingerprint,
# and a reload can restore the other tab's rows.
# ---------------------------------------------------------------------------

def _fingerprint_call_slice() -> str:
    """The dispatch-time keyword CAPTURE that feeds the identity helper.

    Was the call site itself until the multi-witness work, which builds the
    keywords once into `_fingerprint_kwargs` and reuses them: the fresh
    search calls the helper with them immediately, and the additive witness
    path re-calls it with the same capture plus the witnesses that produced
    rows. Reusing one construction is what stops the two describing
    different searches -- but it also means the call site now reads
    `**_fingerprint_kwargs` and would assert nothing.

    Inspecting the capture instead makes this guard cover BOTH call sites,
    which is strictly more than it covered before. A guard that silently
    stops guarding is worse than no guard, so this is asserted, not assumed:
    the call site must actually be fed by this capture.
    """
    src = _read_source()
    # Anchored on the AST, not on leading spaces: matching the literal
    # source made this guard depend on how deeply the block was nested, so
    # hoisting it one level out of a result guard turned five tests red
    # without changing a character of what they check.
    assigns = [
        n for n in ast.walk(ast.parse(src))
        if isinstance(n, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == '_fingerprint_kwargs'
                for t in n.targets)
    ]
    assert len(assigns) == 1, (
        f'expected exactly one _fingerprint_kwargs capture, found '
        f'{len(assigns)} -- two would be two definitions of "what a search '
        f'is", which is the drift this guard exists to catch'
    )
    captured = ast.get_source_segment(src, assigns[0]) or ''
    assert captured, 'could not recover the capture source'
    assert re.search(
        r'compute_parallels_search_fingerprint\(\s*\*\*_fingerprint_kwargs\s*\)',
        src), (
        'the keyword capture is no longer what reaches the identity helper '
        '-- this guard would be inspecting a dict nothing uses'
    )
    return captured


def test_fingerprint_call_passes_every_result_affecting_input():
    """The page must hand the helper every input that changes the returned
    buckets. (What the helper DOES with them is proven by execution in
    tests/test_parallels_fingerprint.py -- this pin only guards the wiring.)"""
    slice_ = _fingerprint_call_slice()
    required = [
        'text', 'engine', 'width', 'chunk_size', 'mode', 'max_freq',
        'filter_text', 'deep_scan',
        'boundary_mode', 'boundary_delimiter', 'boundary_boost',
        'min_boundary_matches', 'min_delimiter_distance',
        'variant_level', 'variant_max_changes',
        'library_mode', 'library_filter', 'restrict', 'excluded',
        'filters',
    ]
    missing = [k for k in required if f'{k}=' not in slice_]
    assert not missing, (
        'the fingerprint call omits result-affecting input(s) -- two tabs '
        'differing only in these would swap rows across a reload: '
        + repr(missing))


def test_fingerprint_call_reads_no_live_widget():
    """Only the Run button is disabled during
    the await, so ANY `.value` read at this call site describes post-edit
    state the engine never used. Everything must be a dispatch capture."""
    slice_ = _fingerprint_call_slice()
    offenders = [ln.strip() for ln in slice_.splitlines() if '.value' in ln]
    assert not offenders, (
        'live widget read(s) at the fingerprint call site: ' + repr(offenders))


def test_fingerprint_call_reads_no_live_page_state():
    """Workflow review: library_mode / library_filter / excluded_manuscript_ids
    were read live from p_state AFTER the await. p_state is mutated by chip
    clicks, so those reads could describe a scope the search never used --
    and the post-search 'hide' pass must filter by the same captures it is
    fingerprinted with."""
    slice_ = _fingerprint_call_slice()
    offenders = [ln.strip() for ln in slice_.splitlines() if 'p_state.' in ln]
    assert not offenders, (
        'live p_state read(s) at the fingerprint call site: ' + repr(offenders))


def test_the_library_hide_pass_uses_the_same_captures_it_is_hashed_with():
    """If the filter reads live p_state while the identity hashes captures,
    the fingerprint describes rows the filter did not produce."""
    src = _read_source()
    assert ("if captured_library_mode == 'hide' and captured_library_filter:"
            in src), (
        'the post-search library filter must use the dispatch captures')


def test_fingerprint_and_meta_use_the_dispatched_text():
    """The textarea stays editable during the await, so
    reading text_input.value after it fingerprints text that was never
    searched -- colliding with a tab that really searched the edited text."""
    slice_ = _fingerprint_call_slice()
    assert 'text=text,' in slice_, (
        'the fingerprint must hash the dispatched text')

    # Two sites build _parallels_search_meta; the history-restore one
    # correctly echoes its stored snapshot. Pin the FRESH-SEARCH one.
    src = _read_source()
    fp_at = src.index('_search_fingerprint = compute_parallels_search_fingerprint(')
    meta_at = src.index('_parallels_search_meta = {', fp_at)
    meta_slice = src[meta_at:meta_at + 200]
    assert "'source_text': text," in meta_slice, (
        'export meta must echo the dispatched text, not the live textarea')


def test_history_restore_stamps_its_own_identity():
    """Workflow review (P1): the composition-history restore wrote the export
    payload but never set p_state.search_fingerprint, so the next snapshot
    persist stamped the restored rows with the PREVIOUS search's identity --
    and a later reload could recover that unrelated search's payload."""
    src = _read_source()
    handler_at = src.index("'warnings': ['restored-from-history'],")
    after = src[handler_at:handler_at + 1800]
    assert 'compute_parallels_search_fingerprint(' in after, (
        'history restore must compute an identity through the shared helper')
    assert 'p_state.search_fingerprint = ' in after, (
        'history restore must stamp p_state, or the stale fingerprint from '
        'the previous search survives into the snapshot')


def test_the_legacy_bootstrap_preserves_the_richer_payload():
    """Workflow review (P1): the no-snapshot branch (a second browser tab is
    enough to reach it) called set_parallels_export directly, overwriting the
    up-to-5,000-row payload with the 250-row user fallback. Harmless while
    results were capped near 200; this PR's uncapped fetch made it lossy."""
    src = _read_source()
    boot_at = src.index("_bootstrap_meta = {'source_text': _legacy_source_text}")
    after = src[boot_at:boot_at + 4200]  # window covers the identity-carry and W4 config-mirror blocks too
    assert 'preserve_or_set_parallels_export(' in after, (
        'the bootstrap branch must not clobber a richer same-search payload')
    assert 'recover_richer_parallels_rows(' in after, (
        'the bootstrap branch should recover the payload tail, like the '
        'snapshot branch above it')
    # Scan CODE only: this block's own comment names the old writer to
    # explain why it is gone, and a substring check over comments is
    # how a gate goes vacuous (or, here, falsely red).
    code = [ln for ln in after.splitlines()
            if not ln.lstrip().startswith('#')]
    bare_writer = [ln for ln in code
                   if 'set_parallels_export(' in ln
                   and 'preserve_or_set_parallels_export(' not in ln]
    assert not bare_writer, (
        'the unconditional writer is still reachable in this branch: '
        + repr(bare_writer))


def test_programmatic_boundary_write_calls_its_handler():
    """NiceGUI fires no event for a programmatic .value write, so the
    boundary help/stats/Advanced-button state stayed as the user last left
    it while letter-level forced 'full'."""
    src = _on_passage_mode_change_source()
    idx = src.index("boundary_mode.value = 'full'")
    after = src[idx:idx + 700]
    assert 'update_boundary_ui()' in after, (
        'forcing boundary_mode without calling its handler leaves the help '
        'text, stats line and Advanced button describing the old mode')


# The page must actually BUILD. Source-text pins cannot execute closures; the
# NameError that took the whole /parallels page down
# (on_passage_mode_change() invoked at build time before
# chunk_size existed) sailed through every source-level gate in this file.
# This is the render-executed test that catches that class.
# ---------------------------------------------------------------------------

_SIM_READY = False


def _ensure_sim():
    global _SIM_READY
    if not _SIM_READY:
        from nicegui.testing.general import prepare_simulation

        prepare_simulation()
        _SIM_READY = True


@pytest.mark.parametrize('available', [True, False])
def test_the_page_builds_without_raising(available, monkeypatch):
    """Build /parallels with the passage index present and absent. Any
    NameError/AttributeError in a build-time code path -- including handler
    invocations like the load-time on_passage_mode_change() -- fails here
    the way it failed before, instead of in production."""
    import asyncio

    import web.pages.parallels as pp
    from web.translations import set_language

    _ensure_sim()
    from nicegui import core, ui
    from nicegui.client import Client

    monkeypatch.setattr(pp, 'passage_available', lambda: available)
    set_language('he')
    try:
        async def _run():
            core.loop = asyncio.get_running_loop()
            with Client(ui.page('/_parallels_probe')) as client:
                with client:
                    pp.create_parallels_page()
            return client

        client = asyncio.run(_run())
    finally:
        set_language('he')
    # The method radio must exist exactly when the index is available.
    radios = [el for el in client.elements.values()
              if type(el).__name__ == 'Radio']
    # `>= 0` would have been vacuous for the unavailable arm (workflow
    # review): assert what each arm actually claims.
    if available:
        assert len(radios) >= 1, 'the method radio must exist'
        assert any(getattr(r, 'value', None) == 'passage' for r in radios), (
            'letter-level must be the pre-selected method'
        )
    else:
        assert all(getattr(r, 'value', None) != 'passage' for r in radios), (
            'with no passage index, no radio may sit on the letter-level '
            'value -- the page would send a method the backend rejects'
        )


# =========================================================================
# The legacy fallback carries its identity, so the
# mixed-pair rule in _same_parallels_search can verify instead of trusting
# source_text.
# =========================================================================

def test_the_fallback_write_stamps_its_identity_beside_it():
    src = _read_source()
    flat = ' '.join(src.split())
    assert ("safe_user_set('parallels_results_fingerprint', "
            '_search_fingerprint)') in flat, (
        'the fresh-search fallback write must stamp '
        "parallels_results_fingerprint with the same _search_fingerprint "
        'it just used for the export payload'
    )


def test_the_bootstrap_folds_the_stamp_into_its_meta():
    src = _read_source()
    flat = ' '.join(src.split())
    assert ("_legacy_fingerprint = _safe_get( "
            "'parallels_results_fingerprint', '') or ''") in flat
    assert ("_bootstrap_meta['search_fingerprint'] = _legacy_fingerprint"
            ) in flat


def test_the_clear_path_clears_the_stamp_with_the_rows():
    """A cleared results list with a surviving stamp would label the NEXT
    legacy bootstrap's empty rows with a dead search's identity."""
    src = _read_source()
    flat = ' '.join(src.split())
    assert ("safe_user_set('parallels_results', []) "
            "safe_user_set('parallels_results_fingerprint', '')") in flat


# =========================================================================
# After a reload the controls sit at build-time
# defaults, so the restore notice must not promise that a bare re-run
# recovers the full list -- it states the original-settings condition.
# =========================================================================

def test_the_restore_notice_states_its_condition():
    src = _read_source()
    assert 'run the search again for the full list' not in src, (
        'the unconditional restore promise is back -- a reload does not'
        ' restore the controls, so a bare re-run is a DIFFERENT search')
    assert 'with its original settings' in src


# =========================================================================
# Configuration restore (closes the OPEN_ISSUES row the PR #325 review
# filed): the snapshot persists the search CONFIGURATION from the same
# dispatch captures the fingerprint hashes, and a reload re-applies it to
# the controls -- so "run the search again" reproduces the search.
# =========================================================================

_CONFIG_KEYS = (
    # 'length' = the passage-length axis; it is part of the
    # search identity, so it must be stashed and fingerprinted like 'width'.
    # 'depth' = the search-depth axis, same rule.
    'engine', 'width', 'length', 'depth',
    'chunk_size', 'mode', 'max_freq', 'deep_scan',
    'boundary_mode', 'boundary_delimiter', 'boundary_boost',
    'min_boundary_matches', 'min_delimiter_distance',
    'variant_level', 'variant_max_changes',
)

#: Identity inputs applied to p_state (not widgets) on restore -- the
#: library scope, advanced filters and Sefaria selection
#: Their value expressions in the stash:
#: _parallels_filters is itself passed to the fingerprint; the Sefaria
#: refs are the restorable PROXY for the fingerprint's filter_text,
#: captured at the same instant get_filter_text() is.
_CONFIG_STATE_KEYS = {
    'filters': '_parallels_filters',
    'library_mode': 'captured_library_mode',
    'library_filter': 'captured_library_filter',
    'sefaria_enabled': 'captured_sefaria_enabled',
}


def _searched_config_slice() -> str:
    src = _read_source()
    idx = src.index('p_state.searched_config = {')
    end = src.index('}', idx)
    return src[idx:end]


def _apply_config_source() -> str:
    tree = ast.parse(_read_source())
    for node in ast.walk(tree):
        if (isinstance(node, ast.FunctionDef)
                and node.name == '_apply_restored_search_config'):
            return ast.get_source_segment(_read_source(), node) or ''
    raise AssertionError('_apply_restored_search_config not found')


def test_the_dispatch_stashes_the_config_from_the_same_captures():
    """Every stashed value must be a captured_* name that the fingerprint
    call also passes -- one list of "what defines a search". A live widget
    read here could describe a configuration the search never used, and a
    name absent from the fingerprint would restore a knob the identity
    does not cover."""
    slice_ = _searched_config_slice()
    fp = _fingerprint_call_slice()
    # Account for EVERY entry: a lenient value regex once skipped a
    # dotted live read (passage_width.value) instead of failing it,
    # and the mutation proof caught the gate green. Count first.
    entries = re.findall(r"'(\w+)':\s*([^,]+),", slice_)
    assert len(entries) == len(_CONFIG_KEYS) + len(_CONFIG_STATE_KEYS), (
        [k for k, _ in entries], 'entry count drifted from the key tables')
    for key, expr in entries:
        expr = expr.strip()
        if key in _CONFIG_STATE_KEYS:
            assert expr == _CONFIG_STATE_KEYS[key], (
                key, expr, 'state-key expression drifted from the table')
            if key != 'sefaria_enabled':
                # sefaria_enabled is the documented proxy for the
                # fingerprint's filter_text; every other expression must
                # itself appear in the identity call.
                assert expr in fp, (expr, 'is not part of the search identity')
            continue
        assert key in _CONFIG_KEYS, ('unexpected config key', key)
        assert re.fullmatch(r'captured_\w+', expr), (
            key, expr, 'must be a bare dispatch capture, never a live read')
        assert expr in fp, (expr, 'is not part of the search identity')


def test_the_snapshot_persists_the_search_config():
    src = _read_source()
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if (isinstance(node, ast.FunctionDef)
                and node.name == '_persist_active_snapshot'):
            seg = ast.get_source_segment(src, node) or ''
            assert "'search_config':" in seg
            assert 'searched_config' in seg
            return
    raise AssertionError('_persist_active_snapshot not found')


def test_the_restore_block_reads_the_search_config_type_guarded():
    """W3: dict('chunk') raises, and the restore's single try/except would
    then skip every LATER step -- exclusions, fingerprint, recovery, the
    notice -- over one corrupt key. isinstance, not coercion."""
    src = _read_source()
    flat = ' '.join(src.split())
    assert ("_raw_search_config = _active_snapshot.get('search_config')"
            ) in flat
    assert ("if isinstance(_raw_search_config, dict)") in flat
    assert "dict( _active_snapshot.get('search_config') or {})" not in flat


def test_the_apply_covers_every_key_and_calls_the_handlers():
    """NiceGUI fires no event for a programmatic .value write, so every
    handler must be called explicitly; and every select/radio value must be
    validated against the widget's own .options so a stale snapshot
    degrades instead of crashing."""
    seg = _apply_config_source()
    for key in _CONFIG_KEYS:
        assert "'%s'" % key in seg, ('apply misses config key', key)
    for handler in ('on_lab_mode_change()', 'on_mode_change()',
                    'update_boundary_ui()', 'on_passage_mode_change()',
                    'on_level_change()', 'on_slider_change()'):
        assert handler in seg, ('handler not called explicitly', handler)
    assert seg.count('.options') >= 5, 'options-validation idiom missing'
    assert 'except Exception' in seg, (
        'a broken snapshot must cost the restore, not the page')


def test_the_apply_runs_at_build_time():
    """The function must actually be CALLED where the old bare init call
    ran -- defining it changes nothing on its own."""
    src = _read_source()
    # (?<!def ) -- the def line itself contains the same substring,
    # so a bare count would pass with the function never invoked.
    calls = re.findall(r'(?<!def )_apply_restored_search_config\(\)', src)
    assert calls, 'the apply function is never invoked'


def test_the_lab_restore_clears_the_method_radio_first():
    """The method radio defaults to letter-level when the index is
    available, and on_passage_mode_change() resolves letter-level + lab
    by turning LAB off. A lab restore that does not first point the
    radio at chunk is therefore undone by its own final init call."""
    seg = _apply_config_source()
    lab_branch = seg[seg.index("if engine == 'lab':"):seg.index('elif engine')]
    assert "method_radio.value = 'chunk'" in lab_branch
    assert lab_branch.index("method_radio.value = 'chunk'") < lab_branch.index(
        'lab_mode.value = True'), 'the radio must be cleared BEFORE lab turns on'


# =========================================================================
# Identity inputs and workflow findings.
# =========================================================================

def test_delimiter_restore_is_engine_independent():
    """W1: the paragraph separator and min-distance are live in EVERY mode
    (never forced or disabled by on_passage_mode_change, and read
    unconditionally by update_boundary_stats), so their restore must sit
    BEFORE the engine != 'passage' gate, not inside it."""
    seg = _apply_config_source()
    gate = seg.index("if engine != 'passage':")
    assert seg.index("cfg.get('boundary_delimiter')") < gate
    assert seg.index("cfg.get('min_delimiter_distance')") < gate


def test_full_mode_min_chunks_never_stomps_the_advanced_select():
    """W2: in 'full' mode the stored min_boundary_matches IS the min-chunks
    value (1-20); written into the Advanced cross-paragraph select it would
    invent a filter the user never chose on the next boundary-mode switch."""
    seg = _apply_config_source()
    idx = seg.index('min_boundary_matches.value = ')
    guard = seg.rindex("cfg.get('boundary_mode') != 'full'", 0, idx)
    assert idx - guard < 600, 'the != full guard is not on this assignment'


def test_the_config_mirror_is_written_read_and_cleared():
    """W4: the config lived only in the TAB snapshot, so a second tab (or a
    lost snapshot) restored rows with build-default controls -- the exact
    defect the snapshot path fixed. The per-user mirror travels with the
    fallback rows and the fingerprint mirror."""
    src = _read_source()
    flat = ' '.join(src.split())
    assert ("safe_user_set('parallels_search_config', "
            'dict(p_state.searched_config))') in flat
    assert "_safe_get('parallels_search_config', None)" in flat
    assert "safe_user_set('parallels_search_config', {})" in flat


def _identity_state_source() -> str:
    tree = ast.parse(_read_source())
    for node in ast.walk(tree):
        if (isinstance(node, ast.FunctionDef)
                and node.name == '_apply_restored_identity_state'):
            return ast.get_source_segment(_read_source(), node) or ''
    raise AssertionError('_apply_restored_identity_state not found')


def test_identity_state_covers_library_and_every_filter_field():
    """These p_state inputs are identity inputs whose
    independent persistence keeps the user's LATEST edits, not what the
    restored search used. The snapshot wins for them, as it already does
    for exclusions."""
    seg = _identity_state_source()
    assert 'sanitize_library_codes' in seg
    assert 'p_state.library_mode' in seg and 'p_state.library_filter' in seg
    for field in ('filter_domains', 'filter_authors', 'filter_works',
                  'filter_include_mode', 'filter_criteria',
                  'filter_material_exclude', 'filter_text_all',
                  'filter_text_any', 'filter_text_not'):
        assert 'p_state.%s' % field in seg, ('filter field missing', field)
    assert '_filters_from_browse' in seg, 'browse handoff must keep priority'
    assert 'except Exception' in seg


def test_identity_state_runs_in_both_restore_branches():
    """The snapshot branch AND the legacy bootstrap must both apply it --
    fixing one restore path and not the other is how the 250-row clobber
    shipped in PR #325."""
    src = _read_source()
    calls = re.findall(r'(?<!def )_apply_restored_identity_state\(\)', src)
    assert len(calls) >= 2, len(calls)


def test_the_deferred_sefaria_restore_honours_the_snapshot_selection():
    src = _read_source()
    flat = ' '.join(src.split())
    assert ("_cfg_sefaria = (_restored_search_config.get('sefaria_enabled')"
            ' if isinstance(_restored_search_config, dict) else None)') in flat
    assert 'if isinstance(_cfg_sefaria, list): stored_enabled = set(_cfg_sefaria)' in flat

# ---------------------------------------------------------------------------
# The SECOND control axis: passage length (spec section 8.1). Width and
# length are different questions and the short profile is not a wider width,
# so it gets its own select rather than another step in the width list.
# ---------------------------------------------------------------------------

def test_the_page_offers_a_passage_length_control():
    import inspect

    import web.pages.parallels as pp
    src = inspect.getsource(pp.create_parallels_page)
    assert 'passage_length = ui.select(' in src
    block = src[src.index('passage_length = ui.select('):][:900]
    assert "'normal'" in block and "'short'" in block and "'long'" in block
    assert "value='normal'" in block, 'normal must remain the default'


def test_every_offered_passage_length_is_a_profile_compose_accepts():
    """The select's keys reach the searcher unchanged: a key with no profile
    would raise there and take the search down. Read from the page's own
    options dict, so a choice added to one side only fails here. A staged
    choice ('very_short', directly after 'short') is two searches:
    `compose()` refuses it, `compose_stages()` gives both, and the page's
    searcher composes through `compose_stages`."""
    import ast
    import inspect

    import web.pages.parallels as pp
    from shared.passage_policy import (LENGTH_PROFILES, STAGED_LENGTHS, compose,
                                       compose_stages)
    src = inspect.getsource(pp.create_parallels_page)
    start = src.index('passage_length = ui.select(')
    opts = src.index('options=', start)
    dict_src = src[src.index('{', opts):src.index('}', opts) + 1]
    keys = [k.value for k in ast.parse(dict_src, mode='eval').body.keys]
    assert keys == ['normal', 'short', 'very_short', 'long']
    assert set(keys) == set(LENGTH_PROFILES) | set(STAGED_LENGTHS)
    for k in keys:
        if k in STAGED_LENGTHS:
            assert len(compose_stages('widest-40', k)) == 2
        else:
            compose('widest-40', k)
    import web.passage_assets as pa
    assert 'policy=compose_stages(preset, length, depth)[stage]' in inspect.getsource(
        pa.get_passage_searcher)


def test_passage_length_is_captured_at_dispatch_and_reaches_the_searcher():
    """A live widget read describes a configuration the search may not have
    used -- the same rule the width control already follows."""
    import inspect

    import web.pages.parallels as pp
    src = inspect.getsource(pp.create_parallels_page)
    assert 'captured_passage_length = passage_length.value' in src
    assert 'length=captured_passage_length' in src


def test_passage_length_is_part_of_the_search_identity():
    """Two searches differing only in passage length are different searches;
    if the fingerprint ignored it, a restore would hand back the wrong
    results."""
    from web.export_state import compute_parallels_search_fingerprint as fp
    base = fp(text='x', engine='passage', width='widest-40')
    assert fp(text='x', engine='passage', width='widest-40',
              length='normal') == base, 'the default must not shift old ids'
    assert fp(text='x', engine='passage', width='widest-40',
              length='short') != base


def test_letter_only_controls_leave_a_non_letter_search_identity_alone():
    """Both letter-level selects keep their value while
    hidden, so an unscoped capture let a chunk search's identity depend on a
    control the chunk engine never read -- and since the reload restore
    re-applies those selects only for engine == 'passage', the reloaded page
    could not reproduce that identity and row recovery silently failed.

    Pinned to the defaults rather than dropped, so no fingerprint recorded
    before the rule changes."""
    src = _read_source()
    scope_at = src.index("if captured_engine != 'passage':")
    fp_at = src.index(
        '_search_fingerprint = compute_parallels_search_fingerprint(')
    assert scope_at < fp_at, 'the scoping must precede the identity call'
    block = src[scope_at:src.index('\n\n', scope_at)]
    assert "captured_passage_width = 'widest-40'" in block
    assert "captured_passage_length = 'normal'" in block


def test_the_pinned_defaults_are_the_ones_that_cost_no_stored_identity():
    """The pin above is only backward-compatible if those two values hash
    exactly as a pre-rule chunk search did: the widget defaults, and (for
    length) a value the payload omits."""
    from web.export_state import compute_parallels_search_fingerprint as fp
    legacy = fp(text='x', engine='chunk', width='widest-40')
    assert fp(text='x', engine='chunk', width='widest-40',
              length='normal') == legacy


# ---------------------------------------------------------------------------
# The THIRD control axis: search depth (DEPTH_PROFILES). The
# engine's default budgets starve long queries -- <5% of a composition's
# postings admitted, real witnesses crowded below the verify cap -- so depth
# raises the three budgets together, as one named profile per step.
# ---------------------------------------------------------------------------

def test_the_page_offers_a_search_depth_control():
    import inspect

    import web.pages.parallels as pp
    src = inspect.getsource(pp.create_parallels_page)
    assert 'passage_depth = ui.select(' in src
    block = src[src.index('passage_depth = ui.select('):][:900]
    assert "'normal'" in block and "'deep'" in block and "'deepest'" in block
    assert "value='normal'" in block, 'normal must remain the default'


def test_search_depth_is_captured_at_dispatch_and_reaches_the_searcher():
    """A live widget read describes a configuration the search may not have
    used -- the same rule the width and length controls already follow."""
    import inspect

    import web.pages.parallels as pp
    src = inspect.getsource(pp.create_parallels_page)
    assert 'captured_passage_depth = passage_depth.value' in src
    assert 'depth=captured_passage_depth' in src


def test_search_depth_is_part_of_the_search_identity():
    """Two searches differing only in depth are different searches (they
    can return different result sets); the default must not shift old ids."""
    from web.export_state import compute_parallels_search_fingerprint as fp
    base = fp(text='x', engine='passage', width='widest-40')
    assert fp(text='x', engine='passage', width='widest-40',
              depth='normal') == base, 'the default must not shift old ids'
    assert fp(text='x', engine='passage', width='widest-40',
              depth='deep') != base
    assert fp(text='x', engine='passage', width='widest-40',
              depth='deep') != fp(text='x', engine='passage',
                                  width='widest-40', depth='deepest')


def test_search_depth_is_pinned_for_non_letter_searches():
    """Same rule as width/length: a control the
    engine never read is not part of that search's identity."""
    src = _read_source()
    scope_at = src.index("if captured_engine != 'passage':")
    block = src[scope_at:src.index('\n\n', scope_at)]
    assert "captured_passage_depth = 'normal'" in block


def test_search_depth_restores_with_the_other_letter_controls():
    """The reload restore re-applies letter selects for engine=='passage';
    depth must be among them or a restored search silently reruns shallow."""
    src = _read_source()
    assert "if cfg.get('depth') in passage_depth.options:" in src
    assert "'depth': captured_passage_depth," in src


def test_letter_options_live_in_the_options_pane_not_the_method_row():
    """The letter-level controls belong in the
    same pane as the chunk options they replace. The earlier shape put them
    in the method row and left the whole Options pane visible-but-disabled,
    so the options a letter-level search actually uses sat far away from the
    four greyed-out ones it does not."""
    src = _read_source()
    opts = src.index("h2(tr('Options')")
    assert src.index('passage_width = ui.select(') > opts, (
        'passage_width must be created inside the Options pane')
    assert src.index('passage_length = ui.select(') > opts
    assert src.index('passage_depth = ui.select(') > opts
    assert 'letter_options_col' in src


def test_the_pane_swaps_contents_by_method_rather_than_greying_out():
    src = _on_passage_mode_change_source()
    true_branch = src[:src.index('else:')]
    false_branch = src[src.index('else:'):]
    assert 'letter_options_col.set_visibility(True)' in true_branch
    assert 'letter_options_col.set_visibility(False)' in false_branch
    for row in ('mode_select', 'chunk_size_row', 'freq_threshold_row',
                'min_chunks_row'):
        assert row in true_branch and row in false_branch, (
            f'{row} must be hidden in letter mode and restored in chunk mode')


def test_hiding_never_replaces_the_force_and_disable_guarantee():
    """Hiding is presentation. web/search_api.py rejects a non-default value
    of any chunk option for method='passage', so forcing + disabling remains
    the actual guarantee and must survive the layout change."""
    src = _on_passage_mode_change_source()
    true_branch = src[:src.index('else:')]
    for widget in ('chunk_size', 'mode_select', 'freq_threshold',
                   'boundary_mode', 'min_chunks_input'):
        assert f'{widget}.disable()' in true_branch


# ---------------------------------------------------------------------------
# The method selector describes each option, accurately: a "?" beside the
# radio (shared/option_help.py, 'search_method'), not a tooltip or a line.
# ---------------------------------------------------------------------------

def _method_lines() -> dict:
    """The Search method entry's per-method lines, by the method they name."""
    from shared import option_help as oh
    return {ln.value: ln.text for ln in oh.entry('search_method').lines
            if ln.value is not None}


def test_each_method_has_its_own_description():
    """`ui.radio` renders ONE QOptionGroup, so a tooltip attached to it fires
    for both options -- hovering "Chunk search" described letter-level search.
    Read by value, because the point is which text belongs to which option:
    a substring test would pass with the two swapped.
    """
    lines = _method_lines()
    assert set(lines) == {'passage', 'chunk'}
    assert lines['passage'] != lines['chunk']
    # Each names what IT is, not what the other is.
    assert 'older method' in lines['chunk']
    assert 'Faster' in lines['passage']


def test_the_method_descriptions_claim_nothing_false():
    """Two of the old tooltip's three claims were not true of the difference
    between the engines. The CHUNK engine strips nikkud too -- per token, at
    tokenization -- and both treat a newline as an ordinary separator, so
    neither ever distinguished the two.
    """
    from shared import option_help as oh
    e = oh.entry('search_method')
    for text in (e.lead, *(ln.text for ln in e.lines)):
        assert 'nikkud' not in text.lower(), (
            f'{text!r}: both engines strip nikkud; it is not a difference')
        assert 'line break' not in text.lower(), (
            f'{text!r}: both engines treat a newline as a space')


def test_the_method_radio_carries_no_group_tooltip():
    """The whole point: a group tooltip cannot be per-option."""
    src = _read_source()
    for node in ast.walk(ast.parse(src)):
        if (isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == 'tooltip'
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == 'method_radio'):
            raise AssertionError(
                'method_radio.tooltip() is back -- it fires for BOTH options'
            )


def test_the_method_help_mark_follows_the_radio():
    """The "?" ticks the method that is selected NOW, so it reads the radio's
    value when it opens; and it hides with the radio when letter-level search
    is unavailable, where there is no choice to explain."""
    src = _read_source()
    assert ("option_help.button(\n"
            "                            'search_method', lambda: method_radio.value)"
            in src), 'the method radio lost its "?", or it no longer reads the radio'
    hidden = src.index("method_radio.style('display: none;')")
    assert 'method_help_btn.set_visibility(False)' in src[hidden:hidden + 200], (
        'the "?" stays on screen beside a hidden method radio')


def test_the_method_row_has_no_badge_and_no_help_line():
    """The "?" replaced both: the radio's own item is the method's name, and
    the line under the row that said what the selected method does is gone."""
    src = _read_source()
    assert 'New! Letter-level search' not in src
    assert "'passage': tr('Letter-level search')" in src
    for gone in ('method_help = ui.label(', '_METHOD_HELP', '_update_method_help'):
        assert gone not in src, f'{gone} is back beside the method radio'


# ---------------------------------------------------------------------------
# One expand chevron per result row.
# ---------------------------------------------------------------------------

def test_a_result_row_draws_exactly_one_expand_chevron():
    """QExpansionItem renders its own chevron and rotates it on open. The
    header slot added a SECOND one that nothing ever rotated, so expanding a
    row turned one arrow and left the other pointing down
    (each result showed two down arrows).
    """
    src = _read_source()
    for node in ast.walk(ast.parse(src)):
        if not (isinstance(node, ast.FunctionDef)
                and node.name == 'create_parallel_item'):
            continue
        for sub in ast.walk(node):
            if not (isinstance(sub, ast.Call)
                    and isinstance(sub.func, ast.Attribute)
                    and sub.func.attr == 'icon'
                    and sub.args
                    and isinstance(sub.args[0], ast.Constant)):
                continue
            assert sub.args[0].value != 'expand_more', (
                'a second, non-rotating chevron is back in the header slot'
            )
        return
    raise AssertionError('create_parallel_item not found')


# ---------------------------------------------------------------------------
# The options pane must sit BESIDE the text, not below it.
# ---------------------------------------------------------------------------

def _left_column_style() -> str:
    """The inline style of the flex column that holds the text input: the
    `.style(...)` chained on its `.classes('... parallels-text-pane')`."""
    src = _read_source()
    for node in ast.walk(ast.parse(src)):
        if not (isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == 'style'
                and node.args
                and isinstance(node.args[0], ast.Constant)):
            continue
        inner = node.func.value
        if (isinstance(inner, ast.Call) and isinstance(inner.func, ast.Attribute)
                and inner.func.attr == 'classes' and inner.args
                and isinstance(inner.args[0], ast.Constant)
                and 'parallels-text-pane' in str(inner.args[0].value)):
            return node.args[0].value
    raise AssertionError('the text-input column was not found')


def test_the_text_column_cannot_push_the_options_pane_off_its_side():
    """The row holding both columns wraps on its items' starting widths.
    A column that starts from its contents (`flex-grow`, basis auto) or whose
    minimum is `auto` lets a wide child -- an 88-character help sentence in
    the method row, then the ~700 px paragraph separator row -- drop the
    options pane, and Find Parallels, under the text. The column starts from 0
    and its minimum is a fixed 24rem, or the whole row on a phone.
    (Rendered: tests/render_smoke/test_parallels_panes_side_by_side_render_smoke.py.)
    """
    style = _left_column_style()
    assert 'flex: 1 1 0%' in style, (
        'the text column must start from 0, not from its contents')
    assert 'min-width: min(100%, 24rem)' in style, (
        'the text column needs a fixed minimum, not auto')


# ---------------------------------------------------------------------------
# Lab Mode belongs with the chunk options.
# ---------------------------------------------------------------------------

def test_lab_mode_is_defined_in_the_options_pane_not_the_method_row():
    """It is a third BACKEND, not a third search method; beside the two radio
    options it read as a peer of them."""
    src = _read_source()
    lab = src.index('lab_mode = ui.checkbox(')
    options_heading = src.index("h2(tr('Options')")
    assert lab > options_heading, (
        'lab_mode is still defined above the options pane'
    )


def test_lab_mode_follows_the_chunk_visibility_rule():
    """A control hidden by hand in one branch and forgotten in the other is
    how a hidden checkbox stays ON."""
    src = _read_source()
    assert src.count('lab_mode_row') >= 3, (
        'lab_mode_row must be created AND switched in both branches'
    )


def test_the_lab_mode_handler_is_registered_after_the_widget_exists():
    """The `.on()` call is the ONLY build-time reference to the widget. Above
    its definition it is a NameError, which takes the whole page down with a
    500 -- this page has that exact history."""
    src = _read_source()
    definition = src.index('lab_mode = ui.checkbox(')
    registration = src.index("lab_mode.on('update:model-value'")
    assert registration > definition, (
        'lab_mode.on(...) runs before lab_mode exists'
    )


# ---------------------------------------------------------------------------
# The boundary stats cannot creep back on a blur.
# ---------------------------------------------------------------------------

def test_the_boundary_stats_are_guarded_at_their_source():
    """`text_input.on('blur', update_boundary_stats)` calls this directly, so
    hiding the label from the method handler alone would have "N boundaries
    detected" reappear the moment a letter-level user clicked out of the
    textarea."""
    src = _read_source()
    for node in ast.walk(ast.parse(src)):
        if not (isinstance(node, ast.FunctionDef)
                and node.name == 'update_boundary_stats'):
            continue
        body = ast.get_source_segment(src, node) or ''
        guard = body.index('_letter_level_selected()')
        first_try = body.index('try:')
        assert guard < first_try, (
            'the method guard must come before the stats are computed'
        )
        return
    raise AssertionError('update_boundary_stats not found')


def _method_branch_calls(target: str, attr: str) -> dict:
    """For `on_passage_mode_change`, the literal argument each branch passes
    to `<target>.<attr>(...)`, keyed by branch ('if' / 'else').

    An AST test rather than a render one: NiceGUI's User harness does not
    deliver a Quasar option group's `update:model-value`, so a simulated
    method switch changes nothing and any render test of it passes
    vacuously. What CAN be checked decisively is that both branches act, and
    in opposite directions -- which is exactly the mutation that survived
    (deleting the un-hide left the row visible by default, so the pinned-to-
    chunk render could not tell).
    """
    src = _read_source()
    for node in ast.walk(ast.parse(src)):
        if not (isinstance(node, ast.FunctionDef)
                and node.name == 'on_passage_mode_change'):
            continue
        out = {}
        # The FIRST `if` in this function is the lab-mode exclusivity check,
        # which has no else. The method branch is the one with both halves.
        for sub in node.body:
            if not (isinstance(sub, ast.If) and sub.orelse):
                continue
            for branch, body in (('if', sub.body), ('else', sub.orelse)):
                for inner in ast.walk(ast.Module(body=body, type_ignores=[])):
                    if (isinstance(inner, ast.Call)
                            and isinstance(inner.func, ast.Attribute)
                            and inner.func.attr == attr
                            and isinstance(inner.func.value, ast.Name)
                            and inner.func.value.id == target
                            and inner.args
                            and isinstance(inner.args[0], ast.Constant)):
                        out[branch] = inner.args[0].value
        return out
    raise AssertionError('on_passage_mode_change not found')


def test_the_paragraph_settings_are_hidden_AND_restored():
    """One-way hiding is the easy half. Without the restore, a user who
    glances at letter-level search loses the paragraph controls for the rest
    of the session."""
    calls = _method_branch_calls('boundary_row', 'set_visibility')
    assert calls.get('if') is False, 'letter-level must hide them'
    assert calls.get('else') is True, (
        'nothing restores the paragraph settings when chunk is re-selected'
    )


def test_the_paragraph_help_labels_are_recomputed_not_just_unhidden():
    """They are inline-styled by `update_boundary_ui`, and which of them
    belongs on screen depends on the boundary mode and on whether the text
    has any breaks -- so the chunk branch recomputes rather than un-hides."""
    src = _read_source()
    for node in ast.walk(ast.parse(src)):
        if not (isinstance(node, ast.FunctionDef)
                and node.name == 'on_passage_mode_change'):
            continue
        for sub in node.body:
            if not (isinstance(sub, ast.If) and sub.orelse):
                continue
            names = {
                inner.func.id for inner in ast.walk(
                    ast.Module(body=sub.orelse, type_ignores=[]))
                if isinstance(inner, ast.Call)
                and isinstance(inner.func, ast.Name)
            }
            assert 'update_boundary_ui' in names, (
                'the chunk branch must recompute the boundary labels'
            )
            return
    raise AssertionError('on_passage_mode_change not found')

# ---------------------------------------------------------------------------
# Max frequency counts PAGE HITS, and the label has to say so.
# ---------------------------------------------------------------------------

def _freq_block() -> str:
    src = _read_source()
    start = src.index('as freq_threshold_row:')
    return src[start:src.index('min_chunks_row', start)]


def _freq_help_label() -> str:
    """The line under the freq slider: the Max frequency lead line of
    shared/option_help.py, the same as the desktop's tooltip."""
    from shared import option_help as oh
    assert "ui.label(option_help.lead('max_frequency'))" in _freq_block(), (
        'no help label under the frequency slider')
    return oh.entry('max_frequency').lead


def test_the_frequency_label_does_not_promise_manuscripts():
    """`shared/search_engine.py` tests `len(hits) > max_freq` against
    `searcher.search(query, 50).hits` -- a truncated top-50 of Tantivy
    DOCUMENTS, and a document is a page. Eleven pages of one manuscript trip a
    threshold of ten, and hits outside the selected filters count too, because
    manuscript restrictions and regex verification happen afterwards.

    A change retired the "manuscripts" wording in docs/SEARCH_API.md and even
    edited this string's Hebrew, but left the English label behind.
    """
    label = _freq_help_label()
    assert 'manuscript' not in label.lower(), (
        f'the frequency label promises manuscripts again: {label!r}'
    )
    assert 'page' in label.lower(), 'it must say what it actually counts'


def test_the_frequency_help_says_the_upper_half_is_inert():
    """The retrieval is hard-capped at 50, so no value at or above 50 can ever
    fire -- and 50 is the slider's DEFAULT, so the control does nothing until
    it is dragged left. Measured in 5cd2bb7e: identical results at
    50 / 100 / 1000 / 100000. The line under the slider says what it counts;
    its "?" says that 50 or more turns it off."""
    from shared import option_help as oh
    assert "option_help.heading('max_frequency')" in _freq_block()
    assert any('50' in ln.text for ln in oh.entry('max_frequency').lines_for(oh.WEB)), (
        'nothing tells the user the default setting disables the filter'
    )


def test_the_frequency_label_is_translated():
    """`tr()` falls back to the English string when a key is missing, so an
    untranslated label renders perfectly in the wrong language."""
    from web.translations import tr, set_language, get_language
    label = _freq_help_label()
    saved = get_language()
    try:
        set_language('he')
        rendered = tr(label)
    finally:
        set_language(saved)
    assert rendered != label, f'{label!r} has no Hebrew entry'
    assert any('\u0590' <= ch <= '\u05ea' for ch in rendered)


def test_letter_level_never_shows_the_chunk_method_sentence(monkeypatch):
    """The paragraph-mode line ("Every chunk of the text, regardless of paragraph
    breaks.") sits outside the row letter-level hides, and update_boundary_help
    showed it again (page open, and through update_boundary_ui after the hide).
    Built for real: opening in letter-level, switching to chunk, switching back."""
    import asyncio

    import web.pages.parallels as pp
    from web.components import option_help as oh
    from web.translations import set_language

    _ensure_sim()
    from nicegui import core, ui
    from nicegui.client import Client

    monkeypatch.setattr(pp, 'passage_available', lambda: True)
    set_language('en')
    try:
        async def _run():
            core.loop = asyncio.get_running_loop()
            with Client(ui.page('/_parallels_help_line_probe')) as client:
                with client:
                    pp.create_parallels_page()
            return client

        client = asyncio.run(_run())

        full_line = oh.choice_lines('paragraph_search')['full']
        method = next(el for el in client.elements.values()
                      if type(el).__name__ == 'Radio' and el.value == 'passage')

        def shown_lines():
            """Every label on screen that carries the chunk-method sentence."""
            return [el.id for el in client.elements.values()
                    if type(el).__name__ == 'Label' and el.text == full_line
                    and el._style.get('display') != 'none']

        def choose(value):
            """What a click does: the value, then its update:model-value handlers
            (the simulation does not deliver a Quasar option group's event)."""
            method.value = value
            handlers = [listener.handler for listener in method._event_listeners.values()
                        if getattr(listener.handler, '__name__', '') == 'on_passage_mode_change']
            assert len(handlers) == 1
            with client:
                handlers[0]()

        assert shown_lines() == [], 'the page opens in letter-level with the chunk sentence'
        choose('chunk')
        assert len(shown_lines()) == 1, 'the chunk method explains its paragraph mode'
        choose('passage')
        assert shown_lines() == [], 'back to letter-level, the chunk sentence stays'
    finally:
        set_language('he')
