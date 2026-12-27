# -*- coding: utf-8 -*-
"""
Help Center - Dicta Genizah Search

Comprehensive bilingual (English/Hebrew) documentation and tutorials for researchers.
Based on the desktop Help.html but adapted for the web application.
"""

from typing import Mapping

from nicegui import ui
from shared.transcription_credits import served_reading_lines
from web.translations import get_language
from web import video_tour
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.discovery_assets import discovery_available
from web.atlas_assets import atlas_preview_available
from web.passage_assets import (
    passage_available,
    passage_multi_witness_available,
)
from web.components.typography import h1, h2, h3
from web.pages.help_joins_lab import joins_lab_help
from shared import option_help  # what each search option does, the same as its "?" says
from shared.genizah_translations import TRANSLATIONS
from shared.discovery_band_labels import (
    BAND_LABELS,
    band_label,
    band_measurement_status,
    NUMERATOR_LABEL,
    DENOMINATOR_LABEL,
    DRAW_SIZE_LABEL,
)



def _reading_note(lang: str) -> str:
    """MiDRASH-Dicta's credit under MiDRASH's citation, while it is served."""
    return ''.join(f'\n**{line.partition(":")[0]}:**{line.partition(":")[2]}\n' for line in served_reading_lines(lang))


def _md(content: str = '', *, extras=None, **kwargs):
    """`ui.markdown`, with a list that follows a line of text still a list.

    Markdown needs a blank line before a list; without one, "**Features:**" and the "- " lines
    under it ran together into one paragraph, in some fifteen sections of this page in both
    languages. markdown2's `cuddled-lists` reads them as lists."""
    extras = list(ui.markdown.default_extras if extras is None else extras)
    # help-md: its code (a sign, a query) in a grey box, as in the desktop Help (common.css).
    return ui.markdown(content, extras=extras + ['cuddled-lists'], **kwargs).classes('help-md')

# ---------------------------------------------------------------------------
# The confidence section has both language call sites and a TOC entry: the
# public launch depends on this report being published, and it is where each
# tier's unit and status are recorded. It renders BELOW the
# practical computed-identifications card, on the same `discovery_available()`
# gate, and is kept short and easy to
# follow: the estimand prose is stated once for the section instead of
# once per tier, an ungraded tier stops after its count and status rather than
# printing four more placeholder lines, and the two-bucket rule and limitations
# paragraph moved out entirely because the practical card already carries them.
#
# "Confidence Bands & Methods" methods section, rendered QUALITATIVELY. A flag-gated,
# bilingual SECTION inside this Help page (never a new route), with per-band
# anchors for tooltip deep-links. Band labels are rendered THROUGH
# shared.discovery_band_labels (never re-worded here); only the section's own
# field labels + placeholders are local UI copy. The body card + its TOC entry
# are each independently gated on discovery_available(). noindex
# until the public launch is driven separately in web/main.py.
#
# NO precision percentage, confidence interval, weighted estimate or strata
# table is reachable from this section, or from any discovery surface,
# tooltip included. The band-labels module's per-band precision-copy
# formatter is DELIBERATELY NOT imported here -- it has no surface caller
# and is retained ONLY for offline/report use (e.g. the
# certification measurement record). Each band's status is instead rendered
# qualitatively via `band_measurement_status()`. See
# tests/render_smoke/discovery_honesty_gate.py for the shared no-numbers
# gate every later discovery surface suite imports.
# ---------------------------------------------------------------------------

# Unique marker class so a render-smoke test can scope its assertions (esp. the
# no-"certified"/no-מאושר word gate) to THIS section — the word מאושר legitimately
# appears elsewhere in the Help page (the Joins-Lab "confirmed join" copy).
_CONFIDENCE_SECTION_CLASS = 'discovery-methods-section'

# The limitations PARAGRAPH's own marker class.
# A MARKUP HOOK ONLY: the wording of _LIMITATIONS_TEXT and its heading are
# untouched.
#
# The paragraph does not sit in the methods card
# (below): it renders inside the practical computed-identifications
# card, under `_COMPUTED_ID_SECTION_CLASS`. The BINDING is unchanged, because it
# was always to THIS paragraph class and never to whatever card encloses it --
# which is exactly why the move cost nothing. Read "the enclosing card" below as
# the computed-identifications card.
#
# What it is for: the shared honesty gate's accuracy/rate detector fires on
# qualitative error-rate language ("a small minority ... a low single-digit
# share ... is misattributed"), and that wording is the approved qualitative
# rewrite. The exception is therefore bound to ONE
# registered ELEMENT rather than carved out of the lexicon -- so the same words
# on a findings row, on an error path, inside an envelope, or in a NEIGHBOURING
# subsection of this same card remain a violation.
#
# _CONFIDENCE_SECTION_CLASS above is NOT a limitations selector: it is applied
# to the whole methods CARD and therefore covers the bucket-rule and
# novelty-check subsections too. That is why this class exists.
# `tests/render_smoke/discovery_honesty_gate.py::D06A_QUALITATIVE_SCOPES` holds
# exactly this string and is pinned to it by a lazy-import equality assertion.
_LIMITATIONS_PARAGRAPH_CLASS = 'discovery-methods-limitations'

# The practical computed-identifications card's scope class.
#
# The honesty gate scans a CSS CLASS, not a NiceGUI `.mark()` marker, and
# the methods card is not the scope class on this page -- so
# `assert_discovery_honesty(scope_selector=...)` needs something to
# bind to for a gate to run over the real /help render. This class is what the
# honesty tests scope to.
#
# NOT registered in D06A_QUALITATIVE_SCOPES, and it must never be: the card
# encloses the limitations paragraph, so registering the CARD would exempt every
# neighbouring subsection inside it -- the precise leak the paragraph-level
# binding exists to prevent.
_COMPUTED_ID_SECTION_CLASS = 'discovery-computed-id-section'

_CONFIDENCE_TOC_TITLE = {
    'en': 'Confidence Bands and Methods',
    'he': 'דרגות ודאות ושיטות',
}

# Short and easy to follow: three
# sentences, and no dangling cross-reference: this
# section no longer carries the "Known limitations" subsection (it moved to the
# practical card), so pointing at it "below" would have sent the reader nowhere.
_CONFIDENCE_INTRO = {
    'en': (
        'Each tier below says how many identifications it holds and whether anyone has '
        'graded it — in words, never as a percentage or an interval. Grading is done on a '
        'sample and describes the tier as a whole, so it is never a probability for a single '
        'identification, and every identification remains an unreviewed algorithmic match. '
        'Where a tier has not been graded, this says so.'
    ),
    'he': (
        'כל דרגה למטה מציינת כמה זיהויים היא כוללת ואם דורגה — במילים, לעולם לא כאחוז או '
        'כטווח. הדירוג נעשה על מדגם ומתאר את הדרגה כולה, ולכן אינו הסתברות לזיהוי בודד, וכל '
        'זיהוי נותר התאמה אלגוריתמית שלא נבדקה. דרגה שלא דורגה — כך נאמר עליה.'
    ),
}

_CONFIDENCE_FIELD_LABELS = {
    # Not "Population (shipped claims in this band)": a
    # parenthetical would restate the field for an audience that already knows
    # what a population is, and puzzled the one that does not.
    'population': {
        'en': 'Identifications in this tier',
        'he': 'זיהויים בדרגה זו',
    },
    'unit': {'en': 'Unit of measurement', 'he': 'יחידת מדידה'},
    'sample': {'en': 'Sample size', 'he': 'גודל המדגם'},
    'status': {'en': 'Measurement status', 'he': 'סטטוס מדידה'},
    'measurement_date': {'en': 'Measurement date', 'he': 'תאריך מדידה'},
    'grader': {'en': 'Grader', 'he': 'מדרג'},
    'audit_status': {'en': 'Audit status', 'he': 'סטטוס ביקורת'},
    'report_id': {'en': 'Report identifier', 'he': 'מזהה דוח'},
}

_CONFIDENCE_PLACEHOLDERS = {
    'not_measured': {'en': 'not yet measured', 'he': 'טרם נמדד'},
    'audit_pending': {'en': 'independent audit pending', 'he': 'ביקורת בלתי-תלויה בהמתנה'},
    'count_unavailable': {'en': 'count unavailable', 'he': 'מספר לא זמין'},
}

# The estimand unit; CI clustered by physical MS.
_CONFIDENCE_UNIT_PROSE = {
    'en': 'per (page, work) claim; confidence interval clustered by physical manuscript',
    'he': 'לכל טענת (עמוד, חיבור); רווח סמך מקובץ לפי כתב-יד פיזי',
}

# The qualitative replacement for a
# weighted-estimate + confidence-interval line. Keyed by the
# band_measurement_status() return value (shared/discovery_band_labels.py) so
# a status change needs no code edit here — only a sidecar data change, same
# discipline as the label table it replaces. Any status this table does not
# (yet) name falls back to the "not yet measured" placeholder.
_MEASUREMENT_STATUS_COPY = {
    'not_measured': {'en': 'not yet measured', 'he': 'טרם נמדד'},
    'measured_pass': {
        'en': 'graded to completion and passed its pre-registered floor',
        'he': 'סווג עד תום ועבר את הסף שנקבע מראש',
    },
    'measured_fail': {
        'en': 'graded to completion; did not pass its pre-registered floor',
        'he': 'סווג עד תום; לא עבר את הסף שנקבע מראש',
    },
    'insufficient_evidence': {
        'en': 'graded; not enough evidence to reach a pass/fail floor',
        'he': 'סווג; אין די ראיות כדי להכריע מעבר או כישלון בסף',
    },
    'measured_audit_pending': {
        'en': 'graded; independent audit pending',
        'he': 'סווג; ביקורת בלתי-תלויה בהמתנה',
    },
}


def _measurement_status_copy(status, lk):
    """The qualitative sentence for a band_measurement_status() value, never a
    bare percentage or interval. Falls back to "not yet measured" for any
    status this table does not name."""
    entry = _MEASUREMENT_STATUS_COPY.get(status) or _MEASUREMENT_STATUS_COPY['not_measured']
    return entry[lk]


# ---------------------------------------------------------------------------
# The two-bucket rule, its known limitations,
# and the novelty check — each rendered qualitatively, in words, exactly ONCE
# per language at section scope (not per band).
# ---------------------------------------------------------------------------

_BUCKET_RULE_HEADING = {'en': 'The two-bucket rule', 'he': 'כלל שתי הקבוצות'}

# MAIN_POOL_SENTENCE is the SINGLE source of the bucket-rule wording on this
# page. A test asserts that shared.discovery_main_pool.main_pool_sentence()
# returns this text byte-identical, so the rule can never be described two
# different ways on two surfaces.
MAIN_POOL_SENTENCE = {
    'en': (
        'A fragment is treated as a probable identification when it matches the work across '
        'more than one leaf, or covers almost a whole page on its own. Everything else appears '
        'under ‘more matches’.'
    ),
    'he': (
        'קטע נחשב לזיהוי סביר כאשר הוא תואם את החיבור ביותר מדף אחד, או מכסה כמעט עמוד שלם '
        'בפני עצמו. כל השאר מופיע תחת ‘התאמות נוספות’.'
    ),
}

# The second bucket means insufficient evidence, never "probably wrong" — a
# distinction the sketch's own honesty gate exists to protect.
_SECOND_BUCKET_MEANING = {
    'en': (
        'The second group does not mean the match is wrong — it means there was not enough '
        'evidence for the rule above. It holds probable quotations, shared wording, unresolved '
        'ties, missing signals, and genuinely indeterminate cases alike.'
    ),
    'he': (
        'הקבוצה השנייה אינה אומרת שההתאמה שגויה — היא אומרת שלא הייתה מספיק ראיה לכלל '
        'שלמעלה. היא כוללת ציטוטים אפשריים, ניסוח משותף, תיקו שלא הוכרע, סימנים חסרים, '
        'ומקרים שלא ניתן להכריע בהם באופן מובהק, לצד אלה.'
    ),
}

_LIMITATIONS_HEADING = {'en': 'Known limitations, stated plainly', 'he': 'מגבלות ידועות, כפי שהן'}

#: The two SUBSTANTIVE disclosures are kept:
#: the qualitative misattribution rate
#: (the containment residue -- the only place a reader is told how often the
#: main pool is wrong for this reason) and the two-sides-of-one-leaf caveat (the
#: honesty note attached to the multi-folio limb of the main-pool rule itself).
#: Both are short and in a plain register -- the opening list and the actionable
#: closing sentence are verbatim. There is no composition-date caveat: it is a statement
#: about method rather than something a reader must act on.
#:
#: The qualitative rate wording is what makes the ONE named exception
#: load-bearing rather than vacuous: "minority" / "single-digit" are the
#: quantity words and "share" / "misattributed" the rate words the shared
#: gate's accuracy detector fires on (`_QUANTITY_WORDS_*` / `_RATE_WORDS_*` in
#: tests/render_smoke/discovery_honesty_gate.py), and it is compliant ONLY
#: inside `_LIMITATIONS_PARAGRAPH_CLASS` below. The Hebrew quantity token is
#: `חד-ספרתי` with a PLAIN HYPHEN, never a maqaf -- the detector matches the
#: literal, so a typographic "improvement" there silently unbinds the control.
#: `LIMITATIONS_TEXT_SHA256`, in a render-smoke test kept in the private
#: repository, pins this wording.
_LIMITATIONS_TEXT = {
    'en': (
        'Automatic matching can be misled by quotations, formulas, shared wording, short '
        'passages, and errors in the automatic transcription. A larger work that embeds '
        'another text absorbs matches belonging to the embedded passage — a prayer inside a '
        'legal code — so a low single-digit share of the main pool is misattributed this '
        'way. Two pages matching the same work are often two sides of one leaf, not two '
        'independent leaves. Check the image, the text match, and the context before '
        'accepting a suggestion.'
    ),
    'he': (
        'התאמה אוטומטית עלולה לטעות בגלל ציטוטים, נוסחאות, לשון משותפת, קטעים קצרים ושגיאות '
        'בתעתיק האוטומטי. חיבור גדול המשבץ בתוכו טקסט אחר סופג התאמות ששייכות לקטע המשובץ — '
        'תפילה בתוך קובץ הלכתי — ולכן נתח נמוך וחד-ספרתי מהמאגר העיקרי משויך בטעות מסיבה זו. '
        'שני עמודים המתאימים לאותו חיבור הם לעיתים שני צדי אותו דף, ולא שני דפים עצמאיים. '
        'לפני שמקבלים הצעה כדאי לבדוק את התמונה, את התאמת הטקסט ואת ההקשר.'
    ),
}

_NOVELTY_CHECK_HEADING = {'en': 'The novelty check', 'he': 'בדיקת החידוש'}

# The checked-source list, copied VERBATIM from the shipped public wording in
# shared/discovery_display_strings.py::_NOVELTY_HELP (the parenthesis inside
# it). That string has no separate constant to import, so keep the two in step
# by hand, and never add a source name that is not already in it: the list
# names no individual source beyond the already-public ones, only "shelfmark attributions".
_NOVELTY_CHECKED_SOURCES_PLACEHOLDER = {
    'en': (
        'the finding aids we check today — FJMS + NLI catalogues and bibliography, '
        'titles, PGP, FGP, shelfmark attributions'
    ),
    'he': (
        'אמצעי העזר שאנו בודקים כיום — קטלוגים וביבליוגרפיה של FJMS ושל הספרייה הלאומית, '
        'כותרות, PGP, FGP, ייחוסים לפי סימני מדף'
    ),
}

_NOVELTY_CHECK_TEXT = {
    'en': (
        'Every identification is checked against a fixed, enumerable set of finding aids — '
        '{sources}. Even when nothing turns up, the identification behind a candidate is still '
        'an unreviewed algorithmic match, so a candidate is not a confirmed find. Absence from '
        'the finding aids checked is not evidence that a match is correct — it only means the '
        'checked sources do not already record it.'
    ),
    'he': (
        'כל זיהוי נבדק מול קבוצה קבועה וניתנת למניה של אמצעי עזר — {sources}. גם כאשר לא נמצא '
        'דבר, הזיהוי שביסוד המועמד נותר התאמה אלגוריתמית שלא נבדקה, כך שמועמד אינו ממצא '
        'סופי. היעדרות מאמצעי העזר שנבדקו אינה ראיה לכך שההתאמה נכונה — היא אומרת רק '
        'שהמקורות שנבדקו אינם מתעדים אותה כבר.'
    ),
}


#: There is no `_render_bucket_rule_subsection` or
#: `_render_known_limitations_subsection`: both would render copy the
#: practical computed-identifications card now carries, so a reader met the
#: two-bucket rule and the limitations paragraph TWICE on one page -- and a
#: second element carrying `_LIMITATIONS_PARAGRAPH_CLASS` also breaks the
#: wording pin, which digests every element with that class.
#:
#: Their heading/copy CONSTANTS are deliberately kept: `_BUCKET_RULE_HEADING`
#: and `_LIMITATIONS_HEADING` are imported by the render-smoke pins in a
#: test kept in the private repository (the card-boundary
#: control and the "scope is the paragraph, not the heading" assertion), and
#: `_SECOND_BUCKET_MEANING`'s point -- the second group is not "probably wrong"
#: -- is made in the practical card's pane guide instead.


def _render_novelty_check_subsection(lk, text_style):
    """The enumerable checked-source set + the candidate-is-not-a-
    confirmed-find framing."""
    h3(
        _NOVELTY_CHECK_HEADING[lk],
        classes='text-lg font-semibold mt-3 mb-1',
        style='color: var(--text-primary);',
    )
    ui.label(
        _NOVELTY_CHECK_TEXT[lk].format(sources=_NOVELTY_CHECKED_SOURCES_PLACEHOLDER[lk])
    ).style(text_style)

# Per-band deep-link anchor registry (help-confidence-<band>): one anchor
# per band, keyed by the canonical (evidence_source, band) pair. This is the
# SINGLE greppable source of truth for the tooltip deep-link targets
# — never re-derive a competing anchor string elsewhere.
_CONFIDENCE_BAND_ANCHORS = {
    ('track1_direct', 'high_confidence_algorithmic'): 'help-confidence-high_confidence_algorithmic',
    ('track1_direct', 'tier_a'): 'help-confidence-tier_a',
    ('track1_direct', 'screening_rb'): 'help-confidence-screening_rb',
    ('track1_direct', 'screening_canon'): 'help-confidence-screening_canon',
    ('propagated', 'corroborated'): 'help-confidence-corroborated',
    ('propagated', 'weak'): 'help-confidence-weak',
    ('propagated', 'not_evaluated'): 'help-confidence-not_evaluated',
}


def _confidence_lang_key(lang: str) -> str:
    return 'he' if lang == 'he' else 'en'


def _confidence_bands():
    """The 7 (evidence_source, canonical_band_key) pairs in display order —
    sourced from the values module's label table so this never re-lists a
    competing band vocabulary (drift-guarded there)."""
    return list(BAND_LABELS.keys())


def _band_population(band_counts, evidence_source, canonical_band):
    """The RUNTIME display-deduplicated shipped-claim count for a band, trying
    the v1 stored key as a fallback (§5 v1-read-compat). None when absent."""
    if not band_counts:
        return None
    n = band_counts.get((evidence_source, canonical_band))
    if n is None and canonical_band == 'high_confidence_algorithmic':
        n = band_counts.get((evidence_source, 'expert_verified'))
    return n


def _band_precision_row(precision, evidence_source, canonical_band):
    """The band_precision row for a band, trying the v1 stored key as a
    fallback. Returns {} (never None) so downstream .get()/format calls are
    placeholder-safe."""
    if not precision:
        return {}
    row = precision.get((evidence_source, canonical_band))
    if row is None and canonical_band == 'high_confidence_algorithmic':
        row = precision.get((evidence_source, 'expert_verified'))
    return row or {}


def _render_confidence_section(lang, precision, band_counts):
    """Render the flag-gated methods section body card.

    The CALLER must guard this on discovery_available() — the body
    is its OWN conditional card, NOT part of the TOC render loop (that loop
    emits only ui.link TOC entries), so the loop-continue does not gate it.

    Every number below is either a runtime
    COUNT (population, sample size) or absent — no precision percentage, no
    confidence interval, no weighted estimate, no strata table anywhere in
    this section, in either language. Each band's measurement is instead
    explained in words via band_measurement_status(). Three qualitative
    subsections (the two-bucket rule, known limitations, the novelty check)
    render once per language, ahead of the per-band detail.
    """
    lk = _confidence_lang_key(lang)
    rtl = lk == 'he'
    text_style = 'color: var(--text-secondary);' + (
        ' direction: rtl; text-align: right;' if rtl else ''
    )
    col_style = 'direction: rtl; text-align: right;' if rtl else 'direction: ltr;'

    with ui.card().classes(f'w-full p-6 {_CONFIDENCE_SECTION_CLASS}'):
        ui.element('a').props('name="help-confidence"')
        with ui.column().classes('w-full gap-2').style(col_style):
            with ui.row().classes('items-center gap-3 mb-2'):
                ui.icon('analytics').classes('text-2xl text-primary')
                h2(
                    _CONFIDENCE_TOC_TITLE[lk],
                    classes='text-xl font-bold',
                    style='color: var(--text-primary);',
                )

            ui.label(_CONFIDENCE_INTRO[lk]).style(text_style).classes('mb-2')

            # WHAT IS MEASURED, ONCE. It is the same estimand prose for all
            # seven tiers, so rendering it per tier was six repetitions of one
            # sentence -- most of this section's length was repetition, not
            # information.
            ui.label(
                f"{_CONFIDENCE_FIELD_LABELS['unit'][lk]}: {_CONFIDENCE_UNIT_PROSE[lk]}"
            ).style(text_style).classes('mb-2')

            # The bucket rule and the limitations paragraph are NOT rendered
            # here any more -- both now live in the practical
            # computed-identifications card above, so a reader met each of them
            # twice on one page.
            #
            # For the limitations paragraph that was also a CORRECTNESS
            # problem, not only repetition: `LIMITATIONS_TEXT_SHA256` digests
            # the text of EVERY element carrying `_LIMITATIONS_PARAGRAPH_CLASS`,
            # so a second copy silently doubles the digested string and the pin
            # fails on wording nobody touched. Do not re-add it here.
            #
            # The novelty check STAYS: nothing else on the page carries it, and
            # it is the candidate-is-not-a-confirmed-find framing.
            _render_novelty_check_subsection(lk, text_style)

            for evidence_source, canonical_band in _confidence_bands():
                _render_one_band(
                    evidence_source, canonical_band, lang, precision, band_counts, text_style
                )


def _render_one_band(evidence_source, canonical_band, lang, precision, band_counts, text_style):
    """One band's documentation block: a deep-link anchor + its label +
    the field set, each field STRICTLY sourced
    (population from the runtime display-deduplicated shipped count;
    sample split into draw/determinate/successes; registry fields placeholder-
    safe, never fabricated)."""
    lk = _confidence_lang_key(lang)
    fl = _CONFIDENCE_FIELD_LABELS
    ph = _CONFIDENCE_PLACEHOLDERS
    row = _band_precision_row(precision, evidence_source, canonical_band)

    # Per-band anchor (tooltip deep-link target) from the anchor registry;
    # fall back to the derived name if a future band is added to BAND_LABELS but
    # not yet to the registry (fail-safe — the anchor still renders).
    anchor_name = _CONFIDENCE_BAND_ANCHORS.get(
        (evidence_source, canonical_band), f'help-confidence-{canonical_band}'
    )
    ui.element('a').props(f'name="{anchor_name}"')
    h3(
        band_label(evidence_source, canonical_band, lang),
        classes='text-lg font-semibold mt-3 mb-1',
        style='color: var(--text-primary);',
    )

    # population — RUNTIME display-deduplicated shipped-claim count (never the
    # denominator, never raw evidence rows, never the sampling-frame doc).
    n = _band_population(band_counts, evidence_source, canonical_band)
    pop_val = f"{n:,}" if isinstance(n, int) else ph['count_unavailable'][lk]
    ui.label(f"{fl['population'][lk]}: {pop_val}").style(text_style)

    # measurement status — QUALITATIVE ONLY: no percentage, no CI, no
    # strata table. band_measurement_status() is the SAME status-derivation
    # function is_default_eligible() reads — a status change here needs no
    # code edit, only a sidecar data change.
    status = band_measurement_status(row)
    ui.label(f"{fl['status'][lk]}: {_measurement_status_copy(status, lk)}").style(text_style)

    # AN UNGRADED TIER STOPS
    # HERE. Its sample size, date, grader, audit state and report id are all
    # absent, so what rendered was four more lines of "not yet measured" under a
    # status line that had just said exactly that -- and with most tiers
    # ungraded, that repetition WAS this section, which is how a methods page
    # ends up unreadable. Nothing publishable is withheld: the status line above
    # is the honest statement, and it is unconditional.
    if status == 'not_measured':
        return

    # What was not measured is not shown, here and below. A GRADED
    # tier shows only what was measured too: its sample numbers that exist, and the registry
    # fields that are set (no sample line of three "not yet
    # measured", no audit line repeating the "audit pending" its status line already says).
    sample_parts = _measured_sample_parts(row, lk)
    if sample_parts:
        ui.label(f"{fl['sample'][lk]}: " + "; ".join(sample_parts)).style(text_style)

    # the certification registry fields — read via .get(), NEVER fabricated.
    # Each is skipped when absent rather than
    # printed as a placeholder.
    for field in ('measurement_date', 'grader', 'report_id', 'audit_status'):
        value = row.get(field)
        if value:
            ui.label(f"{fl[field][lk]}: {value}").style(text_style)


def _measured_sample_parts(row, lk):
    """The sample's numbers that were measured -- draw, determinate, successes, three distinct
    numbers never conflated with the population -- or [] when none was."""
    parts = []
    for label, key in ((DRAW_SIZE_LABEL, 'draw_size'), (DENOMINATOR_LABEL, 'denominator'),
                       (NUMERATOR_LABEL, 'numerator')):
        value = row.get(key)
        if isinstance(value, int):
            parts.append(f"{label[lk]} {value:,}")
    return parts


def _help_tool_link(label: str, target: str, marker: str, *, rtl: bool = False) -> None:
    """Render a compact native link at the end of a practical help section."""
    arrow = 'arrow_back' if rtl else 'arrow_forward'
    with ui.link(target=target).classes(
        'inline-flex items-center gap-2 min-h-[44px] px-4 py-2 rounded-lg '
        'no-underline font-semibold'
    ).style(
        'color: var(--primary-700); border: 1px solid var(--border-medium); '
        'background: var(--bg-secondary);'
    ).mark(marker):
        ui.label(label)
        ui.icon(arrow).props('aria-hidden=true')


def _render_computed_identifications_help(lang: str) -> None:
    """Practical guide to the current two-level computed-matches interface."""
    is_hebrew = lang == 'he'
    text_style = (
        'color: var(--text-secondary); line-height: 1.75;'
        + (' direction: rtl; text-align: right;' if is_hebrew else '')
    )

    with ui.card().classes(
            f'w-full p-6 {_COMPUTED_ID_SECTION_CLASS}'
    ).mark('help-computed-identifications'):
        ui.element('a').props('name="help-computed-identifications"')
        with ui.row().classes('items-center gap-3 mb-3 flex-wrap'):
            ui.icon('fact_check').classes('text-2xl text-primary').props('aria-hidden=true')
            h2(
                'זיהויים מחושבים (בטא)' if is_hebrew else 'Computed Identifications (Beta)',
                classes='text-xl font-bold',
                style='color: var(--text-primary);',
            )

        ui.label(
            (
                'האתר משווה את התעתיקים האוטומטיים של כתבי־היד לספרייה גדולה של חיבורים '
                'מוכרים, ומציע התאמות טקסטואליות לבדיקה. אלו הצעות אלגוריתמיות, לא זיהויים '
                'שנבדקו בידי חוקר.'
            )
            if is_hebrew
            else (
                'The site compares automatic manuscript transcriptions with a large library of '
                'known works and offers promising textual matches for examination. These are '
                'algorithmic suggestions, not identifications reviewed by a scholar.'
            )
        ).classes('mb-3').style(text_style)

        h3(
            'כך קוראים את הפאנל' if is_hebrew else 'Reading the matches pane',
            classes='text-lg font-semibold mt-2 mb-1',
            style='color: var(--text-primary);',
        )
        _md(
            '''
- **בדף זה** מציג את קבוצת המועמדים הראשית לדף הפתוח.
- **הצג התאמות אפשריות נוספות** פותח מועמדים שלא נכנסו לקבוצה הראשית; אין פירוש הדבר שהם שגויים.
- **בכתב־יד זה** מרכז חיבורים שהוצעו באחד מדפי כתב־היד; התווית **כולל דף זה** מסמנת שהחיבור מופיע גם בדף הפתוח.
- **הצגת התאמת הטקסט** מאפשרת להשוות את קטעי הטקסט שעליהם מבוססת ההצעה.
- **אינו מתאים לקטלוג — לא הוכרע** מציין חוסר התאמה לזיהוי הקטלוגי הקיים, בלי לקבוע אם הקטלוג או ההצעה נכונים.
            '''
            if is_hebrew
            else '''
- **On this page** contains the main group of candidates for the open folio.
- **Show more possible matches** opens candidates outside that first group; it does not mean they are wrong.
- **In this manuscript** gathers works suggested on any page of the manuscript; **includes this page** marks a work also found on the open folio.
- **View text match** lets you compare the passages on which the suggestion is based.
- **Does not correspond to the catalogue — not adjudicated** records a difference from existing catalogue metadata without declaring either side correct.
            ''',
            extras=['rtl'] if is_hebrew else [],
        ).style(text_style)

        # The PAGE, as distinct from the pane above. The card
        # documented the connections pane and then linked to
        # /computed-identifications without saying what is there -- so the
        # corpus-wide surface, which is the one with all the controls, was
        # undocumented.
        #
        # Bucket NAMES are deliberately not written here. They have exactly one
        # definition (`shared.discovery_main_pool.bucket_label`), the page itself
        # never retypes them, and a Help page holding its own copy of them is how
        # a fourth vocabulary for the two pools gets created.
        h3(
            'דף הזיהויים המחושבים' if is_hebrew else 'The Computed Identifications page',
            classes='text-lg font-semibold mt-3 mb-1',
            style='color: var(--text-primary);',
        )
        ui.label(
            (
                'הפאנל מראה את ההתאמות של כתב־היד הפתוח; הדף מציג את כולן יחד, בכל האוסף, '
                'ומאפשר להגיע אליהן לפי חיבור, מחבר או יחס לקטלוג ולא רק לפי סימן מדף. '
                'בדף עצמו, "איך לקרוא את הדף הזה" פורש את ההנחיות שלהלן במלואן.'
            )
            if is_hebrew
            else (
                'The pane shows the matches for the manuscript you are reading; the page '
                'gathers them across the whole corpus, so you can arrive by work, author, or '
                'relationship to the catalogue rather than only by shelfmark. On the page '
                'itself, "How to read this page" expands the guidance below.'
            )
        ).classes('mb-2').style(text_style)
        _md(
            '''
- **אילו ממצאים** מצמצם לפי היחס לאמצעי העזר: כל הממצאים, מועמדים לממצאים חדשים, ממצאים שאינם מתאימים לקטלוג, או אחד מן השניים.
- **באיזה מאגר** מחליף בין קבוצת המועמדים הראשית לבין הרחבה ממנה, לפי אותו כלל שבפאנל.
- **הצג כ** קובע מה נמנה בכל שורה — זיהוי, כתב יד או חיבור — ולצידו מיון: **החזקים תחילה**, **דפים שהותאמו** או **טקסט שהותאם**.
- **תחום החיבור המזוהה**, **מחבר** ו**חיבור** מצמצמים לפי החיבור שזוהה, ולא לפי נושא הקטלוג של כתב־היד.
- סינון המסומן **עדיין לא זמין** חסר את הנתונים הדרושים לו; אין זה כמו סינון שאינו מחזיר דבר.
- המספר בראש הדף מתאר את המהדורה כולה ואינו משתנה בעקבות סינון; השורה שלצד התוצאות מציינת תמיד מה נמנה ברשימה הנוכחית, ולכן שני המספרים יכולים להיות שונים בלי שדבר שגוי.
- **הצגת התאמת הטקסט** פועלת גם כאן, ובשורות הבודדות יש **דיווח על בעיה** — הדרך המהירה להודיע לנו שהצעה שגויה.
            '''
            if is_hebrew
            else '''
- **Which findings** narrows by relationship to the finding aids: all findings, candidates for new finds, those that do not correspond to the catalogue, or either of the two.
- **Which pool** switches between the main group of candidates and the wider one, on the same rule the pane uses.
- **Show as** sets what one row counts — an identification, a manuscript, or a work — and the sort beside it offers **Strongest first**, **Pages matched** or **Matched text**.
- **Domain of the identified work**, **Author** and **Work** narrow by the work that was identified, not by the manuscript's catalogue subject.
- A filter tagged **not available yet** is missing the data it would need; that is not the same as a filter returning nothing.
- The figure at the top of the page describes the whole release and deliberately does not move when you filter; the line beside the results always states what the current list counts, so the two numbers can differ without either being wrong.
- **View text match** works here as well, and individual rows carry **Report a problem** — the quickest way to tell us a suggestion is wrong.
            ''',
            extras=['rtl'] if is_hebrew else [],
        ).style(text_style)

        h3(
            'כיצד בודקים הצעה' if is_hebrew else 'How to evaluate a suggestion',
            classes='text-lg font-semibold mt-3 mb-1',
            style='color: var(--text-primary);',
        )
        ui.label(MAIN_POOL_SENTENCE[lang]).style(text_style)
        ui.label(_LIMITATIONS_TEXT[lang]).classes(_LIMITATIONS_PARAGRAPH_CLASS).style(text_style)
        ui.label(
            (
                'התחילו מן ההתאמה, אבל חזרו תמיד לתמונה, לתעתיק ולהקשר. עד לבדיקת חוקר, '
                'יש לצטט את כתב־היד ואת מקורות הקטלוג — לא את ההצעה כזיהוי ודאי.'
            )
            if is_hebrew
            else (
                'Use the match as a lead, then return to the image, transcription, and context. '
                'Until a scholar has reviewed it, cite the manuscript and catalogue sources — '
                'not the suggestion as an established identification.'
            )
        ).classes('mt-2').style(text_style)

        _help_tool_link(
            'עיון בכל ההתאמות המחושבות' if is_hebrew else 'Explore all computed matches',
            '/computed-identifications',
            'help-computed-identifications-link',
            rtl=is_hebrew,
        )


def _render_visual_atlas_help(lang: str) -> None:
    """Short orientation to the atlas and the claims it does not make."""
    is_hebrew = lang == 'he'
    text_style = (
        'color: var(--text-secondary); line-height: 1.75;'
        + (' direction: rtl; text-align: right;' if is_hebrew else '')
    )

    with ui.card().classes('w-full p-6').mark('help-visual-atlas'):
        ui.element('a').props('name="help-visual-atlas"')
        with ui.row().classes('items-center gap-3 mb-3 flex-wrap'):
            ui.icon('hub').classes('text-2xl text-primary').props('aria-hidden=true')
            h2(
                'אטלס הגניזה החזותי' if is_hebrew else 'The Visual Genizah Atlas',
                classes='text-xl font-bold',
                style='color: var(--text-primary);',
            )

        ui.label(
            (
                'האטלס מציג מבט רחב על קשרים טקסטואליים בין כתבי־יד בכל קורפוס הגניזה. '
                'כתבי־יד בעלי טקסט דומה מתקבצים יחד, וקווים מסמנים קשרים שחושבו ביניהם.'
            )
            if is_hebrew
            else (
                'The atlas gives a corpus-wide view of textual connections between Genizah '
                'manuscripts. Manuscripts with similar text gather into clusters, and lines mark '
                'connections calculated between them.'
            )
        ).classes('mb-2').style(text_style)
        _md(
            '''
- חפשו לפי כותרת או מספר מדף, או התקרבו לאזור שמסקרן אתכם.
- החליפו צביעה לפי תחום או ספרייה, הסתירו ספרייה, או התמקדו במקבץ אחד.
- לחצו על כתב־יד לתצוגה מקדימה, ומשם פתחו את עמוד העיון המלא.
- בטלפון מומלץ לעבור למסך מלא כדי לגרור ולהגדיל בחופשיות.
            '''
            if is_hebrew
            else '''
- Search by title or shelfmark, or zoom into a region that catches your attention.
- Color by domain or library, hide a library, or focus on one constellation.
- Select a manuscript for a preview, then open its full Browse page.
- On a phone, Full screen gives the easiest pan-and-zoom experience.
            ''',
            extras=['rtl'] if is_hebrew else [],
        ).style(text_style)
        ui.label(
            (
                'חשוב: הקרבה במפה משקפת דמיון טקסטואלי שחושב אלגוריתמית — לא מוצא פיזי '
                'משותף ולא צירוף בין קטעים. האטלס נועד לגלות שכנים וקשרים שכדאי לבדוק בכתב־היד.'
            )
            if is_hebrew
            else (
                'Important: proximity reflects algorithmically calculated textual similarity — '
                'not shared physical provenance and not a proposed physical join. Use the atlas '
                'to discover neighbours and connections worth checking in the manuscript.'
            )
        ).classes('mt-2').style(text_style)

        _help_tool_link(
            'פתיחת אטלס הגניזה' if is_hebrew else 'Open the Visual Genizah Atlas',
            '/atlas',
            'help-visual-atlas-link',
            rtl=is_hebrew,
        )


#: Two bullets of "Browse by Shelfmark", only where a dictionary is served, built from the
#: dictionaries served (web/keyboard_shortcuts.py::served_dictionaries): what a click shows, one
#: phrase per dictionary in the panel's tab order, then Friedman's expression search, the box, and
#: Blau's note; then the look-up key, phone chip and Esc. With Blau and Lane the first bullet is
#: the approved release text plus the expression-search sentence, which names
#: the dictionaries that have it: Blau's and Friedman's (tests/test_help_dictionary_bullets.py).
#: Friedman alone must not promise Blau or Lane.
_DICTIONARY_NAMES = ('blau', 'friedman', 'lane')
_EXPRESSION_DICTIONARIES = ('blau', 'friedman')
#: The dictionaries whose cards show a root's stems and open one typed after the root ("דלל X").
_STEM_DICTIONARIES = ('blau', 'friedman')
_DICTIONARY_HELP = {
    'en': {
        'open': "- **Judeo-Arabic dictionaries:** the **עع** button (labelled *Judeo-Arabic dictionaries*) at the "
                "bottom of the text pane turns them on, and the choice is remembered. Click a word of the "
                "transcription to see ",
        'blau': "its entries in Joshua Blau's *Dictionary of Mediaeval Judaeo-Arabic Texts* "
                "([the MiDRASH project's digital edition](https://blau-dict.netlify.app/about.html))",
        'friedman': "its entries in M. A. Friedman's *Dictionary of Medieval Judeo-Arabic for the India Book "
                    "documents and other texts* (based on a machine reading of the dictionary's files; "
                    "it may contain errors)",
        'lane': "its Arabic readings and root in Lane's *Arabic-English Lexicon*",
        'two': "{0} and, in a second tab, {1}",
        'three': "{0} and, in two more tabs, {1} and {2}",
        'expression': " Select several words, or type them, to search {names} for the expression: the "
                      "entries whose headword or quotations hold the words in that order, with a choice of "
                      "how many words may stand between them.",
        'expression_names': {'blau': "Blau's dictionary", 'friedman': "Friedman's dictionary",
                             'both': "Blau's and Friedman's dictionaries"},
        'box': " The box at the top of the panel takes a typed or corrected word, in Hebrew or Arabic letters.",
        'stems': " To open a verb stem, type the root and the stem (דלל X or דלל 10), or press the stem on the "
                 "root's card.",
        'blau_note': " Note: Blau's dictionary records mainly meanings particular to Judeo-Arabic; for verbs "
                     "and inflected forms, type the root or the base form.",
        'key': "- **Looking up a word without the switch:** press **D** or **M**, then click a word (or click "
               "it with **Alt** held); or select words and press **D** or **M**. On a phone, select words and "
               "tap **Look up in the dictionary** under them. **Esc** closes the dictionary.\n",
    },
    'he': {
        'open': "- **מילונים לערבית־יהודית:** הכפתור **עع** (בכותרת \"מילונים לערבית־יהודית\") בתחתית חלונית "
                "הטקסט מפעיל אותם, והבחירה נשמרת. לחיצה על מילה בתעתיק מציגה ",
        'blau': "את ערכיה במילון של יהושע בלאו לטקסטים ערביים־יהודיים מימי הביניים (במהדורה הדיגיטלית של "
                "[פרויקט MiDRASH](https://blau-dict.netlify.app/about.html))",
        'friedman': "את ערכיה במילון הערבית־היהודית מימי הביניים של מרדכי עקיבא פרידמן (מבוסס על קריאה "
                    "ממוכנת של קובצי המילון, וייתכנו בו שגיאות)",
        'lane': "את קריאותיה בערבית ואת שורשה בלקסיקון הערבי-אנגלי של ליין",
        'two': "{0}, ובלשונית שנייה {1}",
        'three': "{0}, ובשתי לשוניות נוספות {1} ו{2}",
        'expression': " בחירה של כמה מילים, או הקלדתן, מחפשת את הביטוי ב{names}: הערכים שבראשם או "
                      "במובאותיהם המילים מופיעות בסדר הזה, ואפשר לבחור כמה מילים מותרות ביניהן.",
        'expression_names': {'blau': "מילון בלאו", 'friedman': "מילון פרידמן", 'both': "מילוני בלאו ופרידמן"},
        'box': " בתיבה שבראש החלונית אפשר להקליד מילה או לתקן אותה, באותיות עבריות או ערביות.",
        'stems': " כדי לפתוח בניין, אפשר להקליד את השורש ואת הבניין (דלל X או דלל 10), או ללחוץ על הבניין "
                 "בכרטיס של השורש.",
        'blau_note': " שימו לב: מילון בלאו מתעד בעיקר הוראות ייחודיות בערבית-יהודית: כדי לחפש פעלים ונטיות "
                     "יש להקליד את השורש או את צורת הבסיס.",
        'key': "- **חיפוש במילון בלי להפעיל את הכפתור:** לחצו על **D** או **M** (או מ) ואז על מילה (או "
               "לחצו עליה כש-**Alt** לחוץ), או בחרו מילים ולחצו על **D** או **M**. בטלפון, בחרו מילים "
               "והקישו על **חיפוש במילון** שמופיע מתחתיהן. **Esc** סוגר את המילון.\n",
    },
}


def dictionary_bullets(lang: str, served: Mapping[str, bool], expressions: Mapping[str, bool]) -> str:
    """The two bullets for the dictionaries in ``served`` (name -> served now, the names of
    ``_DICTIONARY_NAMES``), or '' where none is. The expression-search sentence names only the
    served dictionaries ``expressions`` says have it now (web/keyboard_shortcuts.py::
    expression_dictionaries): Blau's lacks it on a 1.0.0 sidecar, served while the code is on
    the server ahead of the rebuilt file."""
    text = _DICTIONARY_HELP[lang]
    names = [name for name in _DICTIONARY_NAMES if served.get(name)]
    if not names:
        return ''
    shown = [text[name] for name in names]
    joined = shown[0] if len(shown) == 1 else text['two' if len(shown) == 2 else 'three'].format(*shown)
    body = text['open'] + joined + '.'
    searched = [name for name in _EXPRESSION_DICTIONARIES if name in names and expressions.get(name)]
    if searched:
        which = text['expression_names']['both' if len(searched) == 2 else searched[0]]
        body += text['expression'].format(names=which)
    body += text['box']
    if any(name in names for name in _STEM_DICTIONARIES):
        body += text['stems']   # the root's stems: Blau's and Friedman's, not Lane's
    if 'blau' in names:
        body += text['blau_note']
    return body + '\n' + text['key']


def _editions_served() -> bool:
    """The scholarly transcriptions are searched for this reader (web/editions_assets.py): only
    then does Help describe the choice."""
    from web.auth_state import GlobalAuthState
    from web.editions_assets import served_to
    return served_to(GlobalAuthState.is_editor())


def _readings_served() -> bool:
    """MiDRASH-Dicta is searched and shown (shared/new_readings.py): only then does Help
    describe it."""
    from shared.new_readings import open_readings
    return open_readings() is not None


def _word_places_served() -> bool:
    """A word's place on the image is served (shared/word_positions_service.py): only then
    does Help describe it."""
    from shared.word_positions_service import get_word_positions_service
    return get_word_positions_service().is_available()


#: The two automatic transcriptions, under Search, while the second is served.
_READINGS_HELP = {
    'en': ('The automatic transcriptions: MiDRASH-v0.8 and MiDRASH-Dicta', """
The automatic transcription of the MiDRASH project is named **MiDRASH-v0.8**. **MiDRASH-Dicta** is a newer automatic transcription, MiDRASH's as improved by Dicta with Gemini 3.8 Flash. It is added in batches, so not every page has it yet. Both are machine readings and may contain errors: check them against the image.

- **Searching:** a page that has both is searched in both and is still one result; its card names the text that matched. Parallels Search reads MiDRASH-v0.8 only.
- **Reading:** a page that has it opens on MiDRASH-Dicta, unless a scholarly edition comes first, and the version chooser has both. **All pages** shows MiDRASH-v0.8.
- **What is new:** a result found in MiDRASH-Dicta alone, and not in MiDRASH-v0.8 or in a scholarly transcription, is marked **New result**, with the month its text was added. **Matched in / What's new**, beside the count of results, shows **New results only**, or **New results since** a month: those added in that month or later.
- **Credit:** citations, copies, prints and exports name MiDRASH and Dicta where the text is theirs.
"""),
    'he': ('התעתיקים האוטומטיים: MiDRASH-v0.8 ו-MiDRASH-Dicta', """
התעתיק האוטומטי של פרויקט מדרש נקרא **MiDRASH-v0.8**. לצדו יש תעתיק אוטומטי חדש יותר, **MiDRASH-Dicta**: התעתיק של מדרש בשיפורים של דיקטה באמצעות Gemini 3.8 Flash. הוא נוסף במקבצים, ולכן עדיין אינו קיים לכל עמוד. שניהם קריאה של מחשב ועלולות להיות בהם טעויות: בדקו אותם מול התמונה.

- **חיפוש:** עמוד שיש לו שני התעתיקים נבדק בשניהם, והוא עדיין תוצאה אחת; הכרטיס שלה מציין באיזה טקסט נמצאה ההתאמה. חיפוש מקבילות קורא את MiDRASH-v0.8 בלבד.
- **קריאה:** עמוד שיש לו התעתיק החדש נפתח על MiDRASH-Dicta, אלא אם מהדורה מדעית קודמת לו, ובבורר הגרסאות יש את שניהם. **כל העמודים** מציג את MiDRASH-v0.8.
- **מה חדש:** תוצאה שנמצאה רק ב-MiDRASH-Dicta, ולא ב-MiDRASH-v0.8 או בתעתיק מדעי, מסומנת **תוצאה חדשה**, עם החודש שבו נוסף הטקסט שלה. **מקורות ההתאמה / מה חדש**, ליד מספר התוצאות, מציג **תוצאות חדשות בלבד**, או **תוצאות חדשות מ**חודש מסוים: אלה שנוספו בחודש הזה או אחריו.
- **ייחוס:** ציטוטים, העתקות, הדפסות וקובצי ייצוא מציינים את מדרש ואת דיקטה כשהטקסט שלהם.
"""),
}


def _render_readings_help(lang: str) -> None:
    if not _readings_served():
        return
    title, body = _READINGS_HELP[lang]
    rtl = ' direction: rtl; text-align: right;' if lang == 'he' else ''
    h3(title, classes='text-lg font-semibold mb-2 mt-2', style='color: var(--text-primary);' + rtl)
    _md(body, extras=['rtl'] if rtl else None).style('color: var(--text-secondary);' + rtl).classes('mb-4')


#: A word's place on the image: a bullet of "Browse by Shelfmark".
_WORD_PLACES_HELP = {
    'en': "- **Words on the image** (in Quick View too): Point at a word of the text to see its place on the image, or at the image to find the word in the text; a click brings the other side to it. On a phone, tap. A word that could not be placed is shown by its line. The button **Words on image**, beside the line numbers' button and among the image's tools (on a phone, in their ⋮ menu), appears only where the page's words have places, and opens a menu: **Show words on the image** turns this on and off, and below it you choose how a word is shown: **Do not enlarge**, **Enlarge the word where it stands** or **Enlarge it in a corner of the image**, how many times larger, and **A light band along the line**. From the keyboard, Tab into the text and walk its words with the arrow keys\n",
    'he': "- **מילים בתמונה** (גם במבט המהיר): הצביעו על מילה בטקסט כדי לראות את מקומה בתמונה, או על התמונה כדי למצוא את המילה בטקסט; לחיצה מביאה אליה את הצד השני. בטלפון: הקישו. מילה שמקומה המדויק לא נמצא מוצגת לפי השורה שלה. הכפתור **מילים בתמונה**, ליד כפתור מספרי השורות ובין כלי התמונה (בטלפון: בתפריט ⋮ שלהם), מופיע רק כשידועים מקומות המילים בעמוד ופותח תפריט: **הצגת מקום המילים בתמונה** מפעיל ומכבה את הסימון, ומתחתיו בוחרים איך מילה מוצגת: **ללא הגדלה**, **הגדלת המילה במקומה** או **הגדלת המילה בפינת התמונה**, פי כמה להגדיל, ו**פס בהיר לאורך השורה**. במקלדת: עברו לטקסט ב-Tab, ומקשי החיצים עוברים בין המילים\n",
}


def _word_places_bullet(lang: str) -> str:
    return _WORD_PLACES_HELP[lang] if _word_places_served() else ''


#: Measuring on the image: a bullet of "Browse by Shelfmark", whose middle part needs the lines' places too.
_MEASURE_HELP = {
    'en': ("- **Measure:** Where the size of the photograph is known, the image has a scale bar. The ruler among the image's tools, **Measure** (on a phone, in their ⋮ menu), measures on it: drag between two points for the distance in centimetres and the angle to the horizontal, and move either end again if you like.",
           " Press a line of writing for its length, the height of its letters and the distance to the next line; the figures of the whole page are under the image.",
           " The size is known for some of the photographs, mostly Cambridge's and JTS's. Where it is not, **Set the scale by hand** takes it from the ruler in the photograph, for that image only\n"),
    'he': ("- **מדידה:** כשגודל התצלום ידוע, מוצג על התמונה סרגל קנה מידה. הסרגל שבין כלי התמונה, **מדידה** (בטלפון: בתפריט ⋮ שלהם), מודד עליה: גררו בין שתי נקודות כדי לראות את המרחק בסנטימטרים ואת הזווית לקו האופקי; אפשר להזיז שוב כל אחד מהקצוות.",
           " לחצו על שורת כתב כדי לראות את אורכה, את גובה האותיות ואת המרחק לשורה הבאה; נתוני העמוד כולו מופיעים מתחת לתמונה.",
           " הגודל ידוע לחלק מהתצלומים, בעיקר של קיימברידג' ושל JTS. כשהוא אינו ידוע, **כיול ידני** קובע אותו לפי הסרגל שבתצלום, לתמונה הזאת בלבד\n"),
}

#: What fits in a gap: the bullet after it.
_GAP_HELP = {
    'en': "- **What fits in a gap:** Among the image's tools too. Drag across a hole, from the last letter in sight before it to the first one after it, to see about how many letters it held, counting spaces. The letters are measured by the scribe's own hand on that page; where its words are not known, you first mark some clear writing. Under **Do these words fit?** type words to see them over the gap, as wide as this hand would write them, and whether they fit or are too long or too short. Press a word on the image for a copy of it, to move and turn over the gap; **Copy a piece** copies what you drag a box round. The photograph does not change, and the copies are kept in this browser only\n",
    'he': "- **מה נכנס בפער:** גם הוא בין כלי התמונה. גררו לרוחב החור, מהאות הנראית שלפניו עד האות הנראית שאחריו, כדי לראות בערך כמה אותיות היו בו, כולל הרווחים. האותיות נמדדות לפי כתיבתו של הסופר באותו עמוד; כשהמילים שבעמוד אינן ידועות, מסמנים תחילה קטע של כתב ברור. תחת **האם המילים האלה נכנסות?** הקלידו מילים כדי לראות אותן על הפער, ברוחב שבו הסופר הזה היה כותב אותן, ואם הן נכנסות, ארוכות מדי או קצרות מדי. לחצו על מילה בתמונה כדי לקבל עותק שלה, שאפשר להזיז ולסובב מעל הפער; **העתקת קטע** מעתיק את מה שתקיפו במלבן. התצלום אינו משתנה, והעותקים נשמרים בדפדפן הזה בלבד\n",
}


def _measuring_bullets(lang: str) -> str:
    """The image's measuring tools, each only while it is on (shared/image_scale.py, shared/gap_tool.py)."""
    from shared.gap_tool import gap_tool_enabled
    from shared.image_scale import image_scale_enabled
    start, lines, end = _MEASURE_HELP[lang]
    measure = start + (lines if _word_places_served() else '') + end if image_scale_enabled() else ''
    return measure + (_GAP_HELP[lang] if gap_tool_enabled() else '')


#: The Fragment Puzzle's sizes, and its lines of writing, before its export.
_PUZZLE_SIZES_HELP = {
    'en': """**Sizes:**
- Fragments whose photographs were measured come in at their true sizes, so that you can try whether they fit. A scale bar is on the canvas and under the exported picture
- **Same scale:** On, resizing one fragment resizes them all together. Off, each is resized alone. Turning it on brings the measured fragments to one scale again
- A mark under a fragment says that its size is not known, or that it is not at its true size; then **True size** gives it its size back. The × closes a mark
""",
    'he': """**גדלים:**
- קטעים שהתצלומים שלהם נמדדו נכנסים בגודלם האמיתי, כדי שתוכלו לבדוק אם הם מתאימים זה לזה. סרגל קנה מידה מופיע על הקנבס ומתחת לתמונה המיוצאת
- **אותו קנה מידה:** כשהמתג פועל, שינוי הגודל של קטע אחד משנה את כולם יחד. כשהוא כבוי, כל קטע משתנה לבדו. הפעלתו מביאה שוב את הקטעים שנמדדו לאותו קנה מידה
- סימון מתחת לקטע אומר שגודלו לא ידוע או שהוא לא בגודלו האמיתי; במקרה השני, **גודל אמיתי** מחזיר לו את גודלו. ה־× סוגר את הסימון
""",
}
_PUZZLE_LINES_HELP = {
    'en': "- **Extend the lines:** Each fragment's lines of writing go on past its edges as thin lines, in a colour of its own, to show which of them meet. Where a fragment's lines are not known, **Draw a line** lets you drag along one\n",
    'he': "- **הארכת השורות:** שורות הכתב של כל קטע נמשכות אל מעבר לשוליו בקווים דקים, בצבע משלו, כדי לראות אילו מהן נפגשות. כשהשורות של קטע אינן ידועות, **סימון שורה** מאפשר לסמן אחת בגרירה לאורכה\n",
}


def _puzzle_sizes(lang: str) -> str:
    from shared.image_scale import image_scale_enabled
    if not image_scale_enabled():
        return ''
    return _PUZZLE_SIZES_HELP[lang] + (_PUZZLE_LINES_HELP[lang] if _word_places_served() else '') + '\n'


def _catalog_served() -> bool:
    """The catalogue text search is served (web/catalog_assets.py): only then does Help
    describe the Catalog mode and its % sign."""
    from web.catalog_assets import catalog_available
    return catalog_available()


def _shelf_served() -> bool:
    """The shelf tree is served (web/shelfmark_tree_assets.py): only then does Help describe
    Pick from the shelf, whose button exists only there."""
    from web.shelfmark_tree_assets import shelf_tree_available
    return shelf_tree_available()


#: "Pick from the shelf", its card after "Browse by Shelfmark" and its contents entry
#: (v11.0.0, approved with the release texts).
_SHELF_HELP = {
    'en': ('Pick from the shelf', '''
Find a manuscript where it stands on its library's shelf, the way a reader walks along the shelves.

**Opening it:** the shelf button (**Pick from the shelf**) is beside **Go** on Browse by Shelfmark,
beside the go-to box in the header, by the search box on the home page, and wherever a page asks
for a manuscript: the Fragment Puzzle, the Reading Desk, the Joins Lab, a new join, Share a
finding and a comment's shelfmark reference. It opens at the manuscript you are on.

**The columns:** libraries, then collections, volumes and shelfmarks, each column with its count and
a filter box. The library filter also takes a library's code (CUL, RNL, LON). A collection's filter
also finds the volumes and shelfmarks inside it: type `2556.4` in ENA. The breadcrumb above goes
back to any level. On a phone the shelf shows one level at a time.

**Look before you open:** a click on a shelfmark chooses it and shows its details beside the shelf:
- its image, with **previous** and **next** through its other images when it has more than one, and
  **+** / **-** (or the mouse wheel over it) to zoom in and out: drag to move around, double-click to
  fit it again; its title and its other shelfmarks;
- the first pages of its text, as they are stored;
- how many pages it has and how many have text; its catalogue and bibliography entries; its
  scholarly transcriptions; readers' comments;
- its joins: a join's shelfmark takes you to it on the shelf, and its box adds it to your choice;
  the box before **Joins** chooses every join on the shelf at once (pressed again, none);
- links to Ktiv, the library's own viewer (such as the Cambridge Digital Library or Manchester) and
  PGP.

**Opening, and more:** **Open** opens the chosen shelfmark. **Add to List** and **Add to Puzzle**
stand beside it where the shelf opens manuscripts.

**Signs on the shelfmarks:** a green **PGP** for the manuscripts the Princeton Geniza Project
knows, a mark for a scholarly transcription, and a link mark for joins. Hold the pointer on a
shelfmark to see its title.

**Views:** the switch above the shelfmarks shows them as a **list**, a **table** (title, a line of
the text, subject, pages, printed, PGP, edition) or **thumbnails** (small, medium, large or extra
large). In the table and the thumbnails the shelfmarks take most of the window, beside the last
column of collections or volumes. Choosing, ticking and opening work the same in every view, and the
view is kept for next time. The **details** button in the header hides the details beside the shelf,
for more room, and shows them again.

**Several at once:** turn on **Open more than one** (on Browse, the header and the home page) and
tick shelfmarks, or take a whole volume with **Select all in ...**. A bar shows what is chosen;
**Open** opens them side by side in the Reading Desk. From the Reading Desk, the Fragment
Puzzle, a list's **Add from the shelf** and a new join, ticked shelfmarks are added to them. Each
place has its limit (the Reading Desk: 30 manuscripts and 1,000 pages; the Fragment Puzzle: 30; a
join: 30 fragments; a list: 2,000 at a time), and a tick past it is refused with the reason. What
you tick is kept until you use it or clear it, and can be saved as a list.

**The keyboard:** **Tab** and **Shift+Tab** go from list to list (Tab in a filter goes into its list;
**F6** leaves the lists for the buttons and the details, and comes back); in a list the arrows, **Home** / **End** and **Page Up** / **Page Down** move. In a column the arrow forward
opens the row and goes into its list, the arrow back goes to the list before (in Hebrew the arrows are
mirrored). **Space** chooses a shelfmark (with several at once: ticks it), **Enter** opens it; moving onto a
shelfmark with the arrows chooses it too. From a
list: **Shift** or **Ctrl** with an arrow is the previous or next image in the details, **+** / **-** / **0** zoom
it, **1** / **2** / **3** show the shelfmarks as a list, a table or thumbnails and **[** / **]** make the
thumbnails smaller or larger, **S** turns **Open more than one** on or off. With several at once,
**Space** ticks and **Enter** opens what is ticked. **Ctrl+F** goes to the list's filter and **Esc**
back to the list; **Alt+D** hides or shows the details. **W**, on any page (outside a box you type in),
opens Pick from the shelf. Under the image, the arrows beside the zoom turn it a quarter (**R** /
**Shift+R** from a list).

**Quick look:** **Q** on a shelfmark, or the full-screen button under the image in the details, shows its
image filling the window, sharp enough to read, from its first image (on the shelfmark the details show,
from the details' image; a National Library of Russia microfilm from its middle image, past the START
frame and the catalogue card). The arrows go to the previous or
next shelfmark of the list, and past its ends on along the shelf into the next or previous volume or
collection; **Shift** or **Ctrl** with an arrow (or **Up** / **Down**) go to the manuscript's previous or
next image. The buttons' tooltips name their keys. The mouse
wheel, **+** / **-** / **0** zoom, **R** / **Shift+R** turn it, **Space** chooses it (with several at
once: ticks it) and **Enter** opens it. **Esc** or **Q** goes back to the list, at the shelfmark you
looked at last.

**Exclude from the shelf:** in Search, **Exclude known shelfmarks** > **Pick from the shelf** ticks
whole volumes, collections or single shelfmarks, with no limit, and excludes them all.

**On the shelf in Browse:** under a manuscript's title, Browse shows its place on the shelf (library,
collection, volume, and its position in it); each opens the shelf there. **Previous** and **Next
manuscript** follow the shelf, across volumes and collections.
'''),
    'he': ('בחירה מהמדף', '''
מצאו כתב יד במקומו על מדף הספרייה, כמו קורא שעובר בין המדפים.

**פתיחה:** כפתור המדף (**בחירה מהמדף**) נמצא ליד **עבור** בעיון לפי מספר מדף, ליד תיבת המעבר שבכותרת,
ליד תיבת החיפוש בדף הבית, ובכל מקום שבו בוחרים כתב יד: פאזל הקטעים, שולחן העיון, מעבדת הצירופים,
צירוף חדש, שיתוף תגלית והפניה למספר מדף בתגובה. הוא נפתח בכתב היד שבו אתם נמצאים.

**העמודות:** ספריות, ואחריהן אוספים, כרכים ומספרי מדף, ובכל עמודה מספר ותיבת סינון. הסינון של
הספריות מקבל גם את קוד הספרייה (CUL, RNL, LON). הסינון של אוסף מוצא גם את הכרכים ומספרי המדף שבתוכו:
הקלידו `2556.4` ב-ENA. שורת הניווט שמעל העמודות מחזירה לכל רמה. בטלפון המדף מוצג רמה אחר רמה.

**הצצה לפני פתיחה:** לחיצה על מספר מדף בוחרת בו ומציגה את פרטיו לצד המדף:
- התמונה, עם **הקודמת** ו**הבאה** בין שאר התמונות כשיש יותר מאחת, ועם **+** / **-** (או גלגלת העכבר
  מעליה) להגדלה ולהקטנה: גררו כדי לזוז בה, ולחיצה כפולה מחזירה אותה לגודלה; הכותרת ומספרי המדף הנוספים;
- תחילת הטקסט, כפי שהוא שמור;
- כמה עמודים יש בו וכמה מהם עם טקסט; רשומות הקטלוג והביבליוגרפיה; תעתיקים מדעיים; הערות קוראים;
- הצירופים: לחיצה על מספר המדף של צירוף מעבירה אליו על המדף, והתיבה שלו מוסיפה אותו לבחירה;
  התיבה שלפני **צירופים** בוחרת בבת אחת את כל הצירופים שעל המדף (לחיצה נוספת: אף אחד מהם);
- קישורים לכתיב, לאתר הספרייה (כמו הספרייה הדיגיטלית של קיימברידג' או מנצ'סטר) ול-PGP.

**פתיחה ועוד:** **פתח** פותח את מספר המדף שנבחר. **הוספה לרשימה** ו**הוספה לפאזל** נמצאים לידו במקומות
שבהם המדף פותח כתבי יד.

**סימנים ליד מספרי המדף:** **PGP** ירוק לכתבי היד המוכרים לפרויקט הגניזה של פרינסטון, סימן לתעתיק
מדעי וסימן קישור לצירופים. העמידו את הסמן על מספר מדף כדי לראות את כותרתו.

**תצוגות:** המתג שמעל מספרי המדף מציג אותם **כרשימה**, **כטבלה** (כותרת, שורה מהטקסט, נושא, עמודים,
דפוס, PGP, מהדורה) או **בתמונות ממוזערות** (קטנות, בינוניות, גדולות או גדולות מאוד). בטבלה ובתמונות
הממוזערות מספרי המדף תופסים את רוב החלון, לצד העמודה האחרונה של האוספים או הכרכים. בחירה, סימון ופתיחה
פועלים אותו דבר בכל תצוגה, והתצוגה נשמרת לפעם הבאה. כפתור **הפרטים** שבכותרת מסתיר את הפרטים שלצד
המדף, כדי לפנות מקום, ומציג אותם שוב.

**כמה בבת אחת:** הפעילו את **פתיחת כמה כתבי יד** (בעיון לפי מספר מדף, בכותרת ובדף הבית) וסמנו מספרי
מדף, או כרך שלם ב**בחירת הכל ב־...**. פס מראה את מה שנבחר; **פתח** פותח אותם זה לצד זה בשולחן
העיון. משולחן העיון, מפאזל הקטעים, מ**הוספה מהמדף** ברשימה ומצירוף חדש, מספרי המדף שסומנו נוספים
אליהם. לכל מקום יש גבול (שולחן העיון: 30 כתבי יד ו-1,000 עמודים; פאזל הקטעים: 30; צירוף: 30
קטעים; רשימה: 2,000 בכל פעם), וסימון שעובר אותו לא מתקבל, עם הסבר. מה שסימנתם נשמר עד שתשתמשו בו או
תנקו אותו, ואפשר לשמור אותו כרשימה.

**המקלדת:** **Tab** ו-**Shift+Tab** עוברים מרשימה לרשימה (Tab בתיבת סינון עובר לרשימה שלה; **F6**
יוצא מהרשימות אל הכפתורים והפרטים, וחוזר); ברשימה זזים בחצים,
ב-**Home** / **End** וב-**Page Up** / **Page Down**. בעמודה, החץ קדימה פותח את השורה ועובר לרשימה שלה,
והחץ אחורה חוזר לרשימה הקודמת (בעברית החצים הפוכים). **רווח** בוחר מספר מדף (בבחירת כמה: מסמן אותו),
ו-**Enter** פותח אותו; גם מעבר בחצים אל מספר מדף בוחר בו. מתוך רשימה: **Shift** או **Ctrl** עם חץ עוברים לתמונה הקודמת או הבאה בפרטים, **+** / **-** / **0**
מגדילים, מקטינים ומחזירים אותה לגודלה, **1** / **2** / **3** מציגים את מספרי המדף כרשימה, כטבלה או
כתמונות ממוזערות, ו-**[** / **]** מקטינים או מגדילים את התמונות הממוזערות. **Ctrl+F** עובר לסינון של
הרשימה ו-**Esc** חוזר לרשימה; **Alt+D** מסתיר או מציג את הפרטים; **S** מפעיל או מכבה את **פתיחת כמה
כתבי יד**. בבחירת כמה, **רווח** מסמן ו-**Enter** פותח את המסומנים. **W**, בכל עמוד (מחוץ לתיבת הקלדה),
פותח את הבחירה מהמדף. מתחת לתמונה, החצים שליד ההגדלה מסובבים אותה ברבע (**R** / **Shift+R** מתוך
רשימה).

**מבט מהיר:** **Q** על מספר מדף, או כפתור המסך המלא שמתחת לתמונה בפרטים, מציג את התמונה שלו על כל
החלון, חדה מספיק לקריאה, מהתמונה הראשונה שלו (על מספר המדף שבפרטים, מהתמונה שבפרטים; מיקרופילם של
הספרייה הלאומית של רוסיה מהתמונה האמצעית, אחרי שקופית ה-START וכרטיס הקטלוג). החצים עוברים למספר המדף הקודם או הבא ברשימה, ומעבר
לקצותיה ממשיכים לאורך המדף אל הכרך או האוסף הבא או הקודם; **Shift** או **Ctrl** עם חץ (או **למעלה** /
**למטה**) עוברים לתמונה הקודמת או הבאה של כתב היד. בחלוניות העזרה של הכפתורים מופיעים המקשים שלהם. גלגלת העכבר ו-**+** / **-** / **0** מגדילים, **R** /
**Shift+R** מסובבים, **רווח** בוחר בו (בבחירת כמה: מסמן אותו) ו-**Enter** פותח אותו. **Esc** או **Q**
חוזרים לרשימה, אל מספר המדף שבו הבטתם אחרון.

**החרגה מהמדף:** בחיפוש, **החרג מספרי מדף מוכרים** > **בחירה מהמדף** מסמן כרכים, אוספים או מספרי מדף
בודדים, בלי גבול, ומחריג את כולם.

**המדף בעיון לפי מספר מדף:** מתחת לכותרת של כתב היד מוצג מקומו על המדף (ספרייה, אוסף, כרך ומיקומו
בו); כל אחד מהם פותח את המדף שם. **כתב היד הקודם** ו**כתב היד הבא** עוברים לפי סדר המדף, גם בין כרכים
ואוספים.
'''),
}


def _with_shelf_entry(toc_items: list, lang: str) -> list:
    """*toc_items* with Pick from the shelf after Browse by Shelfmark where the shelf is served."""
    if not _shelf_served():
        return toc_items
    browse_at = [anchor for anchor, _title in toc_items].index('browse')
    return toc_items[:browse_at + 1] + [('shelf', _SHELF_HELP[lang][0])] + toc_items[browse_at + 1:]


def _render_shelf_help(lang: str) -> None:
    """The Pick from the shelf card, only where the shelf tree is served."""
    if not _shelf_served():
        return
    title, body = _SHELF_HELP[lang]
    rtl = lang == 'he'
    with ui.card().classes('w-full p-6'):
        ui.element('a').props('name="help-shelf"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('shelves').classes('text-2xl text-primary')
            h2(title, classes='text-xl font-bold', style='color: var(--text-primary);')
        if rtl:
            _md(body, extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')
        else:
            _md(body).style('color: var(--text-secondary);')


#: The Catalog mode's line in the search-mode list, placed after Title where it is served
#: (v10.1.0, approved with the release texts).
_CATALOG_MODE_HELP = {
    'en': ('Catalog (%)', "Searches the catalogue information about the manuscripts: the FJMS catalogue, the PGP descriptions and the library titles, in Hebrew and English, with their automatic translations. One result per manuscript, with the catalogue text that matched and its source. Fuzzy search adds plene and defective spellings and close spellings in Latin letters; Automatic translations can be switched off. When you open a manuscript from a result, you see the catalogue records where your words were found."),
    'he': ('קטלוג (%)', 'חיפוש במידע הקטלוגי על כתבי היד: קטלוג FJMS, תיאורי PGP וכותרות הספריות, בעברית ובאנגלית, יחד עם התרגומים האוטומטיים שלהם. תוצאה אחת לכל כתב יד, עם הטקסט מהקטלוג שבו נמצאה ההתאמה ומקורו. "חיפוש מקורב" מוסיף כתיב מלא וחסר וכתיב קרוב באותיות לטיניות; אפשר לכבות את "תרגומים אוטומטיים". כשפותחים כתב יד מתוצאה, מוצגות רשומות הקטלוג שבהן נמצאו המילים.'),
}


def _with_catalog_mode(modes_data: list, lang: str) -> list:
    """*modes_data* with the Catalog line after Title ($) where the catalogue is served."""
    if not _catalog_served():
        return modes_data
    title_at = next(i for i, (mode, _desc) in enumerate(modes_data) if '($)' in mode)
    return modes_data[:title_at + 1] + [_CATALOG_MODE_HELP[lang]] + modes_data[title_at + 1:]


def _search_modes_help(tr) -> str:
    """The Search page's "?" for its mode list and its Variants level, as Markdown: Catalog
    only where it is served."""
    offered = {'search_tab_mode': [v for v in option_help.entry('search_tab_mode').values()
                                   if v != 'Catalog' or _catalog_served()]}
    return '\n'.join(option_help.help_markdown((key,), option_help.WEB, tr, offered.get(key))
                     for key in option_help.SEARCH_TAB)


def _dictionary_bullets(lang: str) -> str:
    """The dictionaries' bullets, or nothing where no dictionary is served to this reader (an
    editor also reads those switched to editors only, as /browse shows them)."""
    from web.auth_state import GlobalAuthState
    from web.keyboard_shortcuts import expression_dictionaries, served_dictionaries
    editor = GlobalAuthState.is_editor()
    return dictionary_bullets(lang, served_dictionaries(editor), expression_dictionaries(editor))


#: The section after the Introduction: the side menu's icon rail, the one
#: sign-in button and its account menu, and the keys (the full list is the `?` card). In Hebrew
#: the rail's arrows sit in <bdi dir="ltr">: a right-to-left line mirrors ‹ and › in some
#: places and not in others, so the wrong ones can show.
_SHORTCUTS_HELP = {
    'en': {
        'title': 'Keyboard Shortcuts and the Side Menu',
        'body': '''
**The side menu:** the **Collapse menu** button (‹) at its top narrows it to a column of icons. Point at an icon to see its name; › widens it again. The site remembers your choice. On a phone the menu opens from ☰, as before.

**Signing in:** the **Sign in** button at the top of the page opens a window for signing in or registering. Once you are signed in, the account icon opens your menu. It starts with what is new for you: an answer to your question or post, another answer in a discussion you joined, and a correction of yours that was approved or not accepted. A number on the icon says how many are new, and goes when you open the menu. Below are the ways to share a finding or ask a question, **My contributions**, **My Profile**, **My Lists**, **My Edits & Comments** and **Logout**.

**Keyboard shortcuts:** press **?** on any page, or choose **Keyboard shortcuts** in the side menu, for the full list. The ones used most:
- **/** — jump to the search box.
- On **Browse**: the arrow keys turn the page, in the direction of the page buttons; **+** and **−** zoom in and out; **0** resets the view; **F** turns the reading mode on and off.
- In **Quick View**: the arrow keys go to the next or previous result, **Shift** and an arrow to the page; **F** full screen; **Enter** opens Browse.
- Dictionaries: see [Browse by Shelfmark](#help-browse).

The keys do nothing while you type in a box or while a window is open.
''',
    },
    'he': {
        'title': 'קיצורי מקלדת ותפריט הצד',
        'body': '''
**תפריט הצד:** הכפתור **כיווץ התפריט** (<bdi dir="ltr">‹</bdi>) שבראשו מצמצם אותו לעמודה של סמלים. הצבעה על סמל מציגה את שמו, ו-<bdi dir="ltr">›</bdi> מרחיב את התפריט שוב. האתר זוכר את הבחירה. בטלפון התפריט נפתח מ-☰, כמו קודם.

**התחברות:** הכפתור **התחברות** שבראש העמוד פותח חלון להתחברות או להרשמה. אחרי ההתחברות, סמל החשבון פותח את התפריט שלכם. בראשו מה שחדש בשבילכם: תשובה לשאלה או לרשומה שלכם, תשובה נוספת בדיון שהשתתפתם בו, ותיקון שלכם שאושר או לא התקבל. מספר על הסמל אומר כמה חדשים יש, ונעלם כשפותחים את התפריט. מתחתיו שיתוף תגלית ושאלה לקהילה, **התרומות שלי**, **הפרופיל שלי**, **הרשימות שלי**, **העריכות וההערות שלי** ו**התנתקות**.

**קיצורי מקלדת:** הקישו **?** בכל עמוד, או בחרו **קיצורי מקלדת** בתפריט הצד, כדי לראות את הרשימה המלאה. השימושיים ביותר:
- **/** — מעבר לתיבת החיפוש.
- ב**עיון**: מקשי החצים מעבירים עמוד, בכיוון של כפתורי העמודים; **+** ו-**−** מגדילים ומקטינים; **0** מאפס את התצוגה; **F** מפעיל ומבטל את מצב הקריאה.
- ב**מבט מהיר**: מקשי החצים עוברים לתוצאה הבאה או הקודמת, **Shift** וחץ לעמוד; **F** מסך מלא; **Enter** פותח את העיון.
- מילונים: ראו [עיון לפי מספר מדף](#help-browse).

המקשים אינם פועלים בזמן הקלדה בתיבה או כשחלון פתוח.
''',
    },
}


def _render_shortcuts_help(lang: str) -> None:
    """The keys, the side menu and signing in: one card, after the Introduction."""
    is_hebrew = lang == 'he'
    text = _SHORTCUTS_HELP[lang]
    with ui.card().classes('w-full p-6').mark('help-shortcuts'):
        ui.element('a').props('name="help-shortcuts"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('keyboard').classes('text-2xl text-primary')
            h2(text['title'], classes='text-xl font-bold', style='color: var(--text-primary);')
        _md(text['body'], extras=['rtl'] if is_hebrew else []).style(
            'color: var(--text-secondary);' + (' direction: rtl; text-align: right;' if is_hebrew else ''))


def create_help_page(precision=None, band_counts=None):
    """Create the comprehensive Help Center page with bilingual content.

    ``precision`` / ``band_counts`` remain accepted for route compatibility;
    the former confidence-band report has been replaced by a practical guide
    to the current reader-facing tools."""

    is_hebrew = get_language() == 'he'

    with ui.column().classes('w-full max-w-4xl mx-auto gap-6 fade-in p-4'):

        h1(
            'מרכז עזרה' if is_hebrew else 'Help Center',
            classes='text-3xl font-bold mb-4',
            style='color: var(--text-primary);'
        )

        # The video tour's chapters are on the Start page (web/video_tour.py), and every version's
        # news is on /whats-new: once a reader has seen the news the header's button goes, and this
        # link is the way to the history.
        with ui.row().classes('items-center gap-x-6 gap-y-0 self-start -mt-6 flex-wrap'):
            with ui.link(target=video_tour.TOUR_PATH).classes(
                'no-underline inline-flex items-center gap-2'
            ).props('data-testid=help-video-tour').style(
                'min-height: 44px; color: var(--primary-700); font-weight: 600;'
            ):
                ui.icon('smart_display').props('aria-hidden=true').classes('text-xl')
                ui.label(video_tour.words('watch_tour', get_language()))
            with ui.link(target='/whats-new').classes(
                'no-underline inline-flex items-center gap-2'
            ).props('data-testid=help-whats-new').style(
                'min-height: 44px; color: var(--primary-700); font-weight: 600;'
            ):
                ui.icon('new_releases').props('aria-hidden=true').classes('text-xl')
                ui.label(TRANSLATIONS["What's New in every version"] if is_hebrew
                         else "What's New in every version")

        with ui.column().classes('w-full gap-6'):
            if is_hebrew:
                _create_hebrew_content(precision=precision, band_counts=band_counts)
            else:
                _create_english_content(precision=precision, band_counts=band_counts)


def _create_english_content(precision=None, band_counts=None):
    """Create the English help content."""

    # === Table of Contents ===
    with ui.card().classes('w-full p-6'):
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('list').classes('text-2xl text-primary')
            h2('Table of Contents', classes='text-xl font-bold', style='color: var(--text-primary);')

        with ui.column().classes('gap-2'):
            toc_items = [
                ('intro', 'Introduction: How it Works'),
                ('shortcuts', _SHORTCUTS_HELP['en']['title']),
                ('search', 'Search'),
                ('responsa', 'Advanced Search'),
                ('filters', 'Focused Search ("Search only in...")'),
                ('search-within', 'Search Within Results'),
                ('exclude-manuscripts', 'Exclude Known Shelfmarks'),
                ('translations', 'Catalog & Metadata Translations'),
                ('parallels', 'Parallels Search'),
                ('joins-lab', 'Joins Lab'),
                ('pgp', 'Princeton Geniza Project (PGP) Data'),
                ('reading-desk', 'Reading Desk'),
                ('browse', 'Browse by Shelfmark'),
                ('catalog-browse', 'Browse by Identification'),
            ]
            toc_items = _with_shelf_entry(toc_items, 'en')
            if discovery_available():
                toc_items.append(('computed-identifications', 'Computed Identifications (Beta)'))
                # Methods section under the
                # SAME gate as the card above and its body card below. The
                # pre-merge code additionally carried an `anchor == 'confidence'
                # and not discovery_available()` continue inside the render loop;
                # it is not restored, because appending under this gate already
                # decides it and a second unreachable guard reads as a real one.
                toc_items.append(('confidence', _CONFIDENCE_TOC_TITLE['en']))
            if atlas_preview_available():
                toc_items.append(('visual-atlas', 'The Visual Genizah Atlas'))
            toc_items.extend([
                ('lists', 'My Lists'),
                ('export', 'Exporting Data'),
                ('api', 'Public API & AI Tools'),
                ('my-library', 'My Library — Local Documents'),
            ])
            if WEB_PUZZLE_ENABLED:
                # Their sections follow Reading Desk, so their entries do too.
                _after_desk = [k for k, _ in toc_items].index('reading-desk') + 1
                toc_items.insert(_after_desk, ('puzzle', 'Fragment Puzzle'))
                toc_items.insert(_after_desk + 1, ('community-publish', 'Community Publishing'))
            for anchor, title in toc_items:
                if not WEB_PUZZLE_ENABLED and anchor in {'puzzle', 'community-publish'}:
                    continue
                ui.link(f'• {title}', f'#help-{anchor}').classes('text-primary hover:underline')

    # === Introduction ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-intro"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('info').classes('text-2xl text-primary')
            h2('Introduction: How it Works', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
**Dicta Genizah Search** provides fast and advanced access to the transcription corpus of the "MiDRASH" project.
The platform is based on a high-speed search engine (Tantivy) and integrates unique algorithms to handle
some of the reading errors from the MiDRASH project's decoding algorithm.

**Citation Requirement:** MiDRASH transcriptions are released under CC-BY-4.0 license, meaning they can be used with proper attribution. If you use the transcriptions, please credit:

> Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., Shmidman, A., Lavee, M., Siew, T., Raziel Kretzmer, V., Vasyutinsky Shapira, D., Olszowy-Schlanger, J., & Gila, Y. (2025). MiDRASH Automatic Transcriptions of the Cairo Geniza Fragments [Data set]. Zenodo.
> https://doi.org/10.5281/zenodo.17734473
{reading}
The site fetches metadata and images from:
- **National Library of Israel**
- **Bodleian Library** at Oxford
- **Cambridge University Library**

*Note:* Some library servers may block access from non-home networks (e.g., mobile hotspots).

**New to the site?** **[Start Here](/start)** in the menu offers guided starting points: manuscripts to browse, prepared searches to try, and a way into the research tools.
        '''.replace('{reading}', _reading_note('en'))).style('color: var(--text-secondary);')

    _render_shortcuts_help('en')

    # === Search ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-search"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('search').classes('text-2xl text-primary')
            h2('Search', classes='text-xl font-bold', style='color: var(--text-primary);')

        ui.label('This is the entry point for free text or metadata searches within the corpus. You can use the shortcuts shown in parentheses below to go directly to your desired search type. For example, type ? and then a space to switch to Variants search.').style('color: var(--text-secondary);').classes('mb-4')

        ui.element('a').props('name="help-search-modes"')
        h3('Search Modes', classes='text-lg font-semibold mb-2', style='color: var(--text-primary);')
        _md(_search_modes_help(str)).style('color: var(--text-secondary);').classes('mb-4')

        modes_data = [
            ('Exact (=)', 'Matches only the word or sequence of words exactly as given (that is, without allowing for errors or spelling variants). To search with gaps between words, fill in the "Gap" field with the desired number (up to 10).'),
            ('Variants (?)', 'Accounts for common letter substitutions in these texts (e.g., Dalet/Resh, He/Het, Vav/Yod). Choose a level: **Basic**, **Extended** or **Maximum** \u2014 a higher level gives broader recall but is slower and brings more irrelevant results. **Num Changes** sets how many letters in each word may be swapped (\u00d71, \u00d72 or \u00d73); each level keeps its own (by default \u00d71 for Basic, \u00d72 for Extended and Maximum). In Settings, under Search > Variant settings, you can switch the level buttons to a slider. Or choose **Fuzzy**, after the levels, to find near spellings instead.'),
            ('Advanced (&)', 'Formerly Responsa Project. Search syntax inspired by the Bar-Ilan Responsa Project, with prefix/suffix expansion, wildcards, spelling variants, and proximity gaps. Also includes a convenient and flexible tabular query builder. Familiar to Responsa Project users; easy to learn for newcomers. See [Advanced Search](#help-responsa) below. Its **Regex** option, beside **Standard**, searches with a regular expression instead: see [Regular expressions](#help-regex).'),
            ('Fuzzy (~)', 'Chosen in Variants mode, after the three levels; the sign ~ still chooses it. Finds near spellings, useful for decoding errors: whole words that differ from the query by one letter (two in words of 5 letters or more) — a letter added, dropped or changed, or two neighbouring letters swapped. A word of one or two letters is searched with the spelling variants of the **Maximum** level of Variants instead.'),
            ('Title ($)', 'Searches within the catalog titles of compositions. With Fuzzy search, the words can appear anywhere in the title, in any order, in plene or defective spelling.'),
            ('Shelfmark (#)', 'Fast search for shelfmarks (e.g., "T-S NS 13.15").'),
            ('PGP Tags', 'Browse manuscripts by topic tags from the Princeton Geniza Project (PGP). See [PGP Data](#help-pgp) below.'),
        ]
        modes_data = _with_catalog_mode(modes_data, 'en')

        with ui.column().classes('gap-3 mb-4'):
            for mode, desc in modes_data:
                with ui.row().classes('gap-2'):
                    ui.label(f'\u2022 {mode}:').classes('font-bold min-w-40').style('color: var(--primary-700);')
                    _md(desc).style('color: var(--text-secondary);')

        _md('''
The **Search History** button (clock icon) near the **Search** button lists your recent searches. Clicking one restores its query with all its settings, then runs the search again.

In **Settings** you can choose what a new search opens with: its search mode and the transcriptions it searches.

**Quick View**, from a result's button, shows its page's image and text over the results, and stays open while the search is still running. The arrow keys move to the next or previous result, **Shift** and an arrow to the next or previous page; **F** turns full screen on and off, and **Enter** opens the page in Browse, with the bar to the search's other results and a way back to Quick View.
        ''').style('color: var(--text-secondary);').classes('mb-4')

        _md('''
After a search, the filters are tags beside the count: **Domains**, **Prints**, **PGP**, **Scholarly transcriptions** and the library filter. A tag opens a short menu, each choice with the number of results it leaves; one that is on is filled. In **Scholarly transcriptions**, **Has scholarly transcription** shows only the results whose page has one -- an FGP or PGP edition in that page's version selector -- and **No scholarly transcription** only those whose page has none, to find pages no one has edited yet. After a search that read the scholarly transcriptions or the translations, **Matched in** shows only the results that matched in one kind of text -- the automatic transcription, a scholarly transcription or a translation -- whatever else their page has; **Scholarly transcriptions**, by contrast, asks whether the page has an edition, wherever the search matched. The result filters stay on for your next search: while one is on, **Reset filters** beside the count clears them all.

The coloured badges on a result -- its library, **PGP**, the scholarly transcription sign, its domains, **Printed** -- open a menu too: show only the results that have it, hide them, or open them in **Browse by Identification** (not for **Printed**).
        ''').style('color: var(--text-secondary);').classes('mb-4')

        if _editions_served():
            h3('Scholarly transcriptions in the search', classes='text-lg font-semibold mb-2 mt-2',
               style='color: var(--text-primary);')
            _md('''
Beside the **Mode**, **Transcriptions** chooses what is searched: **All** -- the automatic and the scholarly transcriptions and their translations together (the default), **Scholarly** -- the scholarly transcriptions only, **Scholarly and translations** -- the scholarly transcriptions and their translations, **Translations only**, or **Automatic only** -- the automatic transcriptions only. The scholarly transcriptions are the editions of the Friedberg Genizah Project (FGP) and of the Princeton Geniza Project (PGP); the translations are theirs too, most of them into English or modern Hebrew. The choice starts at **All** on each new visit, and is highlighted while it is another; a search with another choice that finds nothing offers the other choices (and the catalogue, where it has the words).

A query in English letters is searched as typed, like any other, in the transcriptions and the translations the **Transcriptions** choice reads; when it finds nothing, the page offers the catalogue first, with the number of shelfmarks whose catalogue records hold the words. English words are found in any case. A match in a translation is named *English Translation* or *Hebrew Translation*, with its translator; it never takes the place of the text of a page that matched in a transcription, and it opens on the translation, with the match marked.

Each page is one result. Its card says where the search matched — the automatic transcription, an FGP edition, a PGP edition, with whom to credit — and each edition opens with the match marked in it. When an edition's page could not be identified, the result says so, and the edition is shown with the page the manuscript opens on. Points and signs in an edition do not stop a match: a pointed word is found by its plain spelling. Search Within keeps the choice of the search it narrows.
            ''').style('color: var(--text-secondary);').classes('mb-4')

        _render_readings_help('en')

        h3('Text Position (for join detection)', classes='text-lg font-semibold mb-2 mt-2', style='color: var(--text-primary);')
        _md('''
The **More options** include a **Text Position** selector \u2014 *Anywhere*, *Start of text*, *End of text*, *Line starts*, or *Line ends* \u2014 that works in **every search mode**. It is especially useful for **finding joins** between fragments. For example, if you have part of a phrase at the start of a torn fragment, you can search for the rest of the phrase restricted to the *start* of fragments \u2014 or the *end* of fragments if you are looking for the preceding page of the manuscript. Advanced mode adds finer per-word and per-line control (see [Advanced Search](#help-responsa) below).

Also under **More options**, **Exclude words in the text** hides results whose text contains any of the words you enter (separated by spaces). It reads the transcription; to leave out manuscripts by their catalog entry, use **Catalog description** under **Search only in…**.
        ''').style('color: var(--text-secondary);')

    # === Advanced Search (formerly Responsa-Style) ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-responsa"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('tune').classes('text-2xl text-primary')
            h2('Advanced Search', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
*Formerly Responsa Project: the same search mode, in the same place in the list. Its old sign, R and a space, still works.*

This mode offers two search methods inspired by the Bar-Ilan Responsa Project: a textual syntax with operators for prefixes, suffixes, plene/defective spelling and more; and an intuitive tabular search interface that builds the query for you.
        ''').style('color: var(--text-secondary);').classes('mb-4')

        _md(option_help.help_markdown(option_help.RESPONSA, option_help.WEB, str)).style(
            'color: var(--text-secondary);').classes('mb-4')

        _md('''
**Activation:** Select **Advanced** from the search Mode dropdown, or type `&` followed by a space at the beginning of your query (`R` and a space, its old sign, still works).
        ''').style('color: var(--text-secondary);').classes('mb-4')

        h3('Syntax', classes='text-lg font-semibold mb-2', style='color: var(--text-primary);')

        syntax_data = [
            ('#word', 'Prefixes (24 forms: \u05d5, \u05d4, \u05d1, \u05db, \u05dc, \u05de, \u05e9 + compounds)', '#\u05e9\u05dc\u05d5\u05dd \u2192 \u05d5\u05e9\u05dc\u05d5\u05dd, \u05d4\u05e9\u05dc\u05d5\u05dd, \u05d1\u05e9\u05dc\u05d5\u05dd...'),
            ('word#', 'Suffixes (25 forms: \u05d9, \u05d5, \u05dd, \u05df, \u05d4, \u05da, \u05db\u05dd, \u05db\u05df...)', '\u05e9\u05dc\u05d5\u05dd# \u2192 \u05e9\u05dc\u05d5\u05de\u05dd, \u05e9\u05dc\u05d5\u05de\u05d5, \u05e9\u05dc\u05d5\u05de\u05da...'),
            ('#word#', 'Both prefixes + suffixes (all 600 combinations)', '#\u05e9\u05dc\u05d5\u05dd# \u2192 all combinations'),
            ('word*', 'Any letters after the word, none included', '\u05e9\u05dc\u05d5\u05dd* \u2192 \u05e9\u05dc\u05d5\u05dd, \u05e9\u05dc\u05d5\u05de\u05d5\u05ea, \u05e9\u05dc\u05d5\u05de\u05e0\u05d5...'),
            ('wo*rd', 'Any letters inside the word, none included, as many * as you like', '\u05db*\u05e0\u05d9\u05dd \u2192 \u05db\u05d4\u05e0\u05d9\u05dd, \u05db\u05d5\u05d4\u05e0\u05d9\u05dd, \u05db\u05e0\u05d9\u05dd...'),
            ('*word', 'Any letters before the word, none included', '*\u05e0\u05d9\u05dd \u2192 \u05db\u05d4\u05e0\u05d9\u05dd, \u05d1\u05e0\u05d9\u05dd, \u05e0\u05d9\u05dd...'),
            ('%word', 'Plene/defective spelling (insert/remove \u05d5/\u05d9)', '%\u05e9\u05dc\u05d5\u05dd \u2192 \u05e9\u05dc\u05d5\u05dd, \u05e9\u05dc\u05dd'),
            ('(a/b)', 'OR alternatives', '(\u05e9\u05dc\u05d5\u05dd/\u05e9\u05dc\u05d5\u05de\u05d5\u05ea)'),
            ('[N]', 'Gap of N words', '\u05e8\u05d0\u05d5\u05d1\u05df [3] \u05e9\u05de\u05e2\u05d5\u05df'),
            ('[|N]', 'Gap of N lines (between line groups)', '\u05e8\u05d0\u05d5\u05d1\u05df [|2] \u05e9\u05de\u05e2\u05d5\u05df'),
        ]

        with ui.element('table').classes('w-full mb-4').style('border-collapse: collapse;'):
            with ui.element('thead'):
                with ui.element('tr'):
                    for header in ['Syntax', 'Meaning', 'Example']:
                        with ui.element('th').style('padding: 6px 10px; border-bottom: 2px solid var(--primary-300); color: var(--text-primary); text-align: left;'):
                            ui.label(header).classes('font-bold text-sm')
            with ui.element('tbody'):
                for syntax, meaning, example in syntax_data:
                    with ui.element('tr').style('border-bottom: 1px solid var(--border-color, #e0e0e0);'):
                        with ui.element('td').style('padding: 4px 10px; white-space: nowrap;'):
                            ui.label(syntax).classes('font-mono font-bold text-sm').style('color: var(--primary-700);')
                        with ui.element('td').style('padding: 4px 10px; color: var(--text-secondary);'):
                            ui.label(meaning).classes('text-sm')
                        with ui.element('td').style('padding: 4px 10px; color: var(--text-tertiary, #888);'):
                            ui.label(example).classes('text-sm font-mono')

        _md('Modifiers can be combined, e.g. `#%word*` = prefix expansion + plene variants + wildcard suffix.').style('color: var(--text-secondary);').classes('mb-2')

        _md('*Whole words:* every word of the query is matched as a whole word, the first and the last too: `\u05db\u05d4\u05e0\u05d9\u05dd \u05d2\u05d3\u05d5\u05dc` does not find `\u05db\u05d4\u05e0\u05d9\u05dd \u05d2\u05d3\u05d5\u05dc\u05d9\u05dd`. Brackets inside a word of the text do not get in the way: `\u05e9\u05dc\u05d5\u05dd` finds `\u05e9\u05dc[\u05d5]\u05dd`.').style('color: var(--text-secondary);').classes('mb-2')

        _md('*Stars:* a `*` stands for any letters inside one word, none included -- never a space, a digit or punctuation: `\u05de\u05d0\u05de* \u05e7\u05d5\u05e8*` finds `\u05de\u05d0\u05de\u05ea\u05d9 \u05e7\u05d5\u05e8\u05d9\u05df`, and spelling variants and Judeo-Arabic apply to the letters around it. A `*` can stand anywhere in a word, as often as you like: `*\u05e0\u05d9\u05dd *\u05dc\u05d9\u05dd` finds `\u05db\u05d4\u05e0\u05d9\u05dd \u05d2\u05d3\u05d5\u05dc\u05d9\u05dd`, and `*\u05db\u05d4\u05e0*` finds every word that holds `\u05db\u05d4\u05e0`. A `*` alone matches every word: for any one word, use a gap such as `[1]`. A word with only one or two letters besides its `*` (`\u05db\u05d4*`) matches very many words, so its list may end with "+".').style('color: var(--text-secondary);').classes('mb-2')

        _md('*Across pages:* matches that run from one page into the next are found too, read from the pages that follow each other in the manuscript. When a search with `*` cannot read all of them in good time, the count shows "+" and the results line says which were not searched.').style('color: var(--text-secondary);').classes('mb-4')

        h3('Sub-Options', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary);')
        _md('''
- **Variants**: Enable letter-variant matching on all expanded terms
- **Judeo-Arabic (JA)**: Expand words with the Arabic definite article \u05d0\u05dc- (8 forms per word)
- **Flex Spacing**: Ignore erroneous spaces within words \u2014 very useful given the many spacing errors in automatic transcription, but adds load to the query
- **Bidirectional Gap**: Search for terms in both forward and reverse order
        ''').style('color: var(--text-secondary);').classes('mb-4')

        ui.element('a').props('name="help-regex"')   # Regex's "?" opens here
        h3('Regular expressions', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary);')
        _md('''
**Regex**, at the start of the Advanced row beside **Standard**, searches with a regular expression (the syntax of Python's `re`), for experienced users. With it chosen, the four switches and Tabular Search are hidden, and its own **?** shows this short guide. The old sign, `/` and a space before the query, chooses it, as does a link or a saved search from before.
        ''').style('color: var(--text-secondary);').classes('mb-2')
        _md(option_help.help_markdown(option_help.REGEX, option_help.WEB, str)).style(
            'color: var(--text-secondary);').classes('mb-4')

        ui.element('a').props('name="help-tabular"')   # the builder's "?" opens here
        h3('Tabular Search', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary);')
        _md('''
1. Click the **Tabular Search** button on the line under the search box. From another mode it switches to Advanced
2. Add 2\u20134 **components**, each representing a search term or group
3. Enter one or more **words** per component (multiple words = OR alternatives)
4. Toggle **per-word modifiers**: prefix (#), suffix (#), wildcard (*), plene (%), negation
5. Set the **distance** between components using the spinners, or choose **Within Document** to require every component anywhere in the transcription, in any order (`word1 AND word2`)
6. Watch the **live preview** update in real time
7. Click **Search** to execute the query
        ''').style('color: var(--text-secondary);').classes('mb-4')

        _md('*Note:* When a query stands for too many forms of its words, some options are turned off (variants, Judeo-Arabic, plene and defective spelling), and the page says which.').style('color: var(--text-secondary);')

        h3('Line & Text Position Search', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary);')
        _md('''
In addition to the **Text Position** selector available in every mode (see [Search](#help-search) above), **Advanced mode** supports fine-grained line positioning **per word** and **per line**:
- **|word** — the word must appear at the **start** of a line
- **word|** — the word must appear at the **end** of a line
- **|** (between words) — a **line break**: the following words must start on a new line
- **[|N]** — a **gap of N lines**: skip N lines between line groups. For example `ראובן [|2] שמעון` finds *ראובן*, then *שמעון* **two lines later**.

These positional operators are ideal for **join detection** — build a multi-line query matching how one fragment ends and how the joining fragment begins. The **Tabular Query Builder** provides a visual interface for constructing them.
        ''').style('color: var(--text-secondary);')

    # === Focused Search ("Search only in...") ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-filters"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('filter_list').classes('text-2xl text-primary')
            h2('Focused Search ("Search only in...")', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
Use the **Search only in...** panel (available on both Search and Parallels pages) to narrow results by manuscript properties before searching. This focuses your search on specific subsets of the corpus.

**Available Filters:**
- **Domain:** Filter by classification (e.g., Bible, Talmud, Poetry)
- **Author:** Filter by attributed author
- **Work:** Filter by specific work title
- **Manuscript features:** a window of catalogue criteria — period of copy, language and script, script style and region, vocalization, columns, lines, physical status, material, attributes, and computer-generated measurements. Each list can take "only these" or "all except these"; lines, size and material can come from the catalogue, the measurement, or either. The window shows how many manuscripts match before you apply it. The same window is on the **Browse by Identification** page, which lists the manuscripts themselves
- **Material:** Filter by material type (manuscript vs. printed)

**How it works:**
- Open the collapsible **Search only in...** panel above the search results
- Select one or more filters — the manuscript count updates in real time
- Active filters appear as removable **tags** above the results
- Filters apply to all search modes (Exact, Variants, Advanced, etc.)
- On the Browse page, the domain and author labels open **Browse by Identification**, on that domain or author

**Filter by library:** after searching, the **Filter by library** button in the results bar opens a window where you can **Show only selected** libraries or **Hide selected** libraries. For example, if you want to hide results from RNL, whose complete manuscripts are mostly not from the Cairo Genizah, you can do it here. Your choice is kept for later searches.
        ''').style('color: var(--text-secondary);')

    # === Search Within Results ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-search-within"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('filter_list').classes('text-2xl text-primary')
            h2('Search Within Results', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
After running a search, click **"Search within the results"** in the results header to restrict your next query to only the shelfmarks found in the current result set. This lets you progressively narrow results through multiple refinement steps. The count beside it says how many shelfmarks that is ("133 Results, in 113 shelfmarks"): one shelfmark can have several results.

**How it works:**
- Search for a term (e.g., "חנוכה") — results show all matching manuscripts
- Click "Search within the results" — a badge appears on the search bar
- Type a second term (e.g., "נרות") and search — results are restricted to shelfmarks from the first search
- A tag strip shows your refinement chain: [חנוכה] › [נרות]
- Click × on any tag to remove that step and all subsequent steps
- Click "Clear all" to return to unrestricted search

**"Only results with all terms" checkbox:** When your chain has two or more steps, a checkbox appears on the tag strip. Checking it filters the display to show only pages from shelfmarks that appeared in every step's results.

**Cross-mode refinement:** You can mix search modes freely — for example, search by Shelfmark, then refine with a text search, then narrow further with Advanced search. The restriction always operates at the shelfmark level regardless of mode.

**Note:** The restriction works at the manuscript level — if a manuscript contains "חנוכה" on page 1 and "נרות" on page 5, both pages may appear in refined results. Use the "Only results with all terms" checkbox to see only pages from manuscripts that matched all queries.
        ''').style('color: var(--text-secondary);')

    # === Exclude Known Shelfmarks ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-exclude-manuscripts"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('person_remove').classes('text-2xl text-primary')
            h2('Exclude Known Shelfmarks', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
Click **Exclude known shelfmarks** in the "Search only in..." panel (before searching) or in the **Filter Results** panel (after searching) to hide specific shelfmarks from search results. Three methods are available:

**Paste shelfmarks:** The default tab — paste a list of shelfmarks (one per line). Lines starting with # are ignored. Click Apply to resolve and exclude.

**From List:** Expand any saved list to see its shelfmarks with checkboxes. Check entire lists or specific items. Multiple lists can be selected simultaneously.

**From File:** Upload a TXT file (one shelfmark per line) or CSV file (shelfmark column auto-detected). A resolution report shows per-row status — found, not found, or duplicate — before you apply.

**Managing exclusions:**
- Active exclusions appear as red tags in the results bar, one per source with the number of shelfmarks it hides; click a tag to clear that source
- A collapsible "Excluded shelfmarks" section at the bottom of results shows what was hidden and why
- Exclusions persist across searches and page navigation within your session
- Exports (Excel/Word) only include visible manuscripts — excluded items are never exported
- Exclusions are independent of "Search within the results" refinement — they don't affect each other
        ''').style('color: var(--text-secondary);')

    # === Translations ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-translations"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('translate').classes('text-2xl text-primary')
            h2('Catalog & Metadata Translations', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
Catalog data, titles, and scholarly descriptions are available in both Hebrew and English, powered by machine translation via [Dicta Translation](https://translate.dicta.org.il/).

**Toggle:** Use the switch in the sidebar footer (it reads **Translations OFF** or **Translations ON**) to enable translated descriptions in search results, browse views, and catalog dialogs.

When enabled, translated text appears with a clickable **Translated/Original** badge — click to toggle between the translated and original text.
        ''').style('color: var(--text-secondary);')

        _md('''
> **Important:** Translations are machine-generated scholarly aids and may contain errors, including incorrect terminology, hallucinated content, or inconsistent transliterations. Always verify against the original text for research purposes. If you encounter a problematic translation, click the small flag icon next to the translated text to help us improve quality.
        ''').style('color: var(--text-secondary); background: var(--bg-tertiary); border-left: 3px solid var(--warning, #f59e0b); padding: 8px 12px; border-radius: 4px; margin-top: 4px;')

    # === Parallels Search ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-parallels"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('compare_arrows').classes('text-2xl text-primary')
            h2('Parallels Search', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
This tool is designed for researchers wishing to find **parallel texts** for a complete literary composition
(such as a Piyyut, medieval commentary, or other rare work) within the Genizah, thereby locating additional
textual witnesses\u2014both direct and indirect.

Earlier versions of the desktop app called this tool Composition Search.
        ''').style('color: var(--text-secondary);').classes('mb-4')

        if passage_available():
            ui.element('a').props('name="help-search-method"')
            h3('Choosing a Search Method', classes='text-lg font-semibold mb-2', style='color: var(--text-primary);')
            _md('''
The page offers two engines, chosen with the radio buttons above the text box.

**Letter-level search is the default, and it is the one to use unless you need
something specific from the other.**
            ''').style('color: var(--text-secondary);').classes('mb-2')
            _md(option_help.help_markdown(option_help.METHOD, option_help.WEB, str)).style(
                'color: var(--text-secondary);').classes('mb-4')

            h3('How Letter-level Search Works', classes='text-lg font-semibold mb-2', style='color: var(--text-primary);')
            _md('''
Your text and the whole corpus are reduced to a stream of Hebrew base letters:
final forms are folded to their normal form, and everything else \u2014 nikkud,
cantillation, punctuation, digits, Latin characters and all whitespace \u2014 is
dropped. The engine then looks for the longest passages the two streams share.

Because it never sees a word boundary, it is unaffected by the things that most
often break a word-based search of manuscript text: a scribe who splits or joins
words differently, a transcription that reads one letter wrong, a line break in
the middle of a word.

Three controls shape the result:
            ''').style('color: var(--text-secondary);').classes('mb-2')
            ui.element('a').props('name="help-letter-level-options"')
            _md(option_help.help_markdown(option_help.LETTER_LEVEL, option_help.WEB, str)).style(
                'color: var(--text-secondary);').classes('mb-2')
            _md('''
**Marked words.** Mark a word or phrase in your text with an asterisk on each
side, as in `*word*`. The marks do not change the search. A marked word found
close to a parallel is shown with it, and the results offer
**Show only parallels with a marked word nearby**.
            ''').style('color: var(--text-secondary);').classes('mb-4')

        if passage_multi_witness_available():
            h3('Searching With Several Witnesses', classes='text-lg font-semibold mb-2', style='color: var(--text-primary);')
            _md('''
If you have several
manuscript copies of the same composition, the **Witnesses** panel lets you
search with all of them at once and merges the results into one list.

Each witness is searched **separately** and the lists are then combined by rank.
They are never joined into one long query \u2014 that measurably finds *less* than
the best single witness would, because each search has a fixed budget to spend
and a long query spreads it too thin.

**Adding witnesses** \u2014 paste them with **Add witness text** (tick the box if
your paste holds several copies separated by blank lines and they will be split
apart), or tick results you already have and press **Search with these too**.
**Auto-expand** repeats that promotion for you over several rounds.

**What it costs.** Reach goes up and the top of the list gets noisier: more
manuscripts are found, but more of the first page is irrelevant. The sort
control reorders by combined score, by best single match, or by how many
witnesses point at each manuscript \u2014 the last is often the quickest way to see
which results are well attested.

**Witness quality varies enormously.** In one measured set of ten manuscript
witnesses, six found nothing at all and added thousands of junk rows, while the
best found nineteen genuine parallels. Each witness shows how many matches it
contributed, and removing it takes its rows with it.
            ''').style('color: var(--text-secondary);').classes('mb-4')

        h3('How Chunk Search Works', classes='text-lg font-semibold mb-2', style='color: var(--text-primary);')
        _md('''
Unlike a regular search, the engine does **not** search for the entire text as a single unit. The process works as follows:

1. **Chunking:** The software splits your source text into small segments ("chunks") of N words each.
2. **Individual Search:** Each chunk is searched separately in the Genizah database.
3. **Scoring:** If a specific chunk is found in a manuscript, it receives a "score" based on match quality.
4. **Aggregation:** At the end of the process, the software **aggregates** the results\u2014if a manuscript contains many matching chunks, it receives a high score and appears at the top of the list.

You can also search in Lab mode, using an algorithm based on the **Shmidman-Koppel-Porat fingerprinting method**, which encodes Hebrew words into normalized "fingerprints" that allow matching despite spelling variations common in medieval manuscripts.
        ''').style('color: var(--text-secondary);').classes('mb-4')

        ui.element('a').props('name="help-chunk-options"')
        h3('Important Parameters', classes='text-lg font-semibold mb-2', style='color: var(--text-primary);')
        _md('''
These belong to **chunk search** and Lab mode. Letter-level search has its own
three controls, described above.

''' + option_help.help_markdown(option_help.CHUNK, option_help.WEB, str)).style(
            'color: var(--text-secondary);').classes('mb-2')
        ui.element('a').props('name="help-lab"')
        _md(option_help.help_markdown(('lab_mode',), option_help.WEB, str)).style(
            'color: var(--text-secondary);').classes('mb-4')

        h3('Filtering Known Sources', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary);')
        _md('''
A powerful and recommended feature for reducing noise in your results. If your source text quotes Bible verses, Mishnah,
Talmud, or other known texts, you can **load these sources** so matches found in them are filtered separately.

**How to use:**
1. Expand the **"Filter text (exclude known sources)"** panel
2. Click **Tanakh**, **Mishnah**, or **Talmud** to load standard sources from Sefaria
3. Or click **More Sources...** to browse the full Sefaria library
4. Or click **Search Sefaria** to load any text by reference (e.g., "Rashi on Genesis 1")
5. Or click **Add Custom Text** to paste your own reference text

Matches found in your filter texts appear in a separate **"Excluded Results"** section, so you can focus on new parallels. The texts will automatically load in your next search as well, until you remove them.
        ''').style('color: var(--text-secondary);').classes('mb-4')

        ui.element('a').props('name="help-cross-paragraph"')
        h3('Cross-Paragraph Search', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary);')
        _md('''
When searching for parallels to a text that contains paragraph breaks (e.g., a piyyut with stanzas, or a text with section divisions),
you can enable **cross-paragraph search** to specifically find manuscripts that preserve text spanning across these boundaries.

''' + option_help.help_markdown(('paragraph_search',), option_help.WEB, str) + '''

**How to use:**
1. Enter your text with paragraph breaks (or set a custom delimiter like period or colon)
2. Select a **Paragraph search** mode
3. Results that cross paragraph boundaries are marked with a special indicator
        ''').style('color: var(--text-secondary);').classes('mb-4')

        h3('Understanding Results', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary);')
        _md('''
Results are **grouped by manuscript** and sorted by score:
- **Max Score:** The highest-scoring match found in that manuscript
- **Avg Score:** Average score across all matches in the manuscript

What the score counts depends on the method: in **letter-level search** it is
the number of letters the two texts share in that match, so a longer shared
passage scores higher. In **chunk search** it reflects the quality of a matching
chunk. The two are not comparable to each other, and a result list only ever
contains one method's scores.

Click on a result to expand and see your source text alongside the matching
manuscript text, with the matching part **highlighted** for easy comparison.

Once results arrive, **Filter by library** lets you either **Show only selected**
libraries or **Hide selected** ones. Your choice is kept for later searches.
        ''').style('color: var(--text-secondary);')

    # === Joins Lab ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-joins-lab"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('join_inner').classes('text-2xl text-primary')
            h2('Joins Lab', classes='text-xl font-bold', style='color: var(--text-primary);')

        for title, text in joins_lab_help('en'):
            if title:
                h3(title, classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary);')
            _md(text).style('color: var(--text-secondary);')

    # === PGP Information ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-pgp"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('school').classes('text-2xl text-primary')
            h2('Princeton Geniza Project (PGP) Data', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
The system integrates data from the Princeton Geniza Project (PGP)\u2014a scholarly database containing approximately 36,000 cataloged documents with transcriptions, translations, descriptions, and detailed subject tagging.

**PGP Badge in Search Results**

Manuscripts with available PGP data are marked with a green "PGP" badge in search results, so you can quickly identify manuscripts with scholarly transcriptions and additional research information.

**PGP Information in Browse by Shelfmark**

When a manuscript has PGP data, an information panel is displayed showing:
- **Document type** and languages (e.g., Letter, Judeo-Arabic)
- **Subject tags** \u2014 clicking a tag searches for all manuscripts with that topic
- **Description** in English (with translation option)
- **Dating** (including rationale if available)
- **Link to PGP** to view the original document on the Princeton website

**Transcriptions and Translations**

When scholarly transcriptions or translations from the Princeton project are available, they appear in the version selector alongside the automatic transcription. The system automatically prefers a PGP edition (if available) over the automatic reading.

**Search by Tags**

Select **PGP Tags** from the search Mode dropdown to browse manuscripts by topic. Tags are organized into categories (Document Types, Law & Society, Medicine, Trade & Travel, and more) and displayed in a dropdown with Hebrew translations.
        ''').style('color: var(--text-secondary);')

    # === Reading Desk ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-reading-desk"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('auto_stories').classes('text-2xl text-primary')
            h2('Reading Desk', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
Several manuscripts open together: their texts one under another, and their images beside them. The fragments of one document, or any manuscripts you want to compare.

**Opening it:** On **Browse by Shelfmark**, press **Reading Desk** over the text. The desk opens with the manuscript on show. A list, the shelf and a manuscript's joins can open it too, with all their manuscripts at once.

**Adding to it:** Type a shelfmark in the box over the desk, or press **Pick from the shelf** or **Add from List**.

**The text:** Each manuscript has its own version chooser. When all the fragments belong to one PGP document, its edition is shown once, for the whole document; **By fragment** goes back to a text for each.

**The images:** **One at a time** shows one large image beside a strip of small ones. **All images** shows them one under another, and the text follows as you scroll. **Puzzle images**, with two manuscripts or more, shows the saved puzzles of these fragments.

The arrows beside a manuscript's name move it up or down on the desk, and the \u2715 takes it off. **Open in Puzzle** opens the Fragment Puzzle with the desk's manuscripts, and **Back to Page View** closes the desk.
        ''').style('color: var(--text-secondary);')

    # === Fragment Puzzle ===
    _puzzle_card = ui.card().classes('w-full p-6')
    _puzzle_card.set_visibility(WEB_PUZZLE_ENABLED)
    with _puzzle_card:
        ui.element('a').props(f'name="help-puzzle"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('extension').classes('text-2xl text-primary')
            h2('Fragment Puzzle', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
A visual canvas for arranging manuscript fragment images side by side to reconstruct physical joins between Genizah fragments.

**Adding Fragments:**
- Type a shelfmark in the input box and press Enter or click the add button
- From a personal list: open the **Lists** dropdown and select fragments to add
- From known joins: when PGP or FJMS joins are available for a fragment, click the joins button to load all related fragments at once

**Canvas Controls:**
- **Zoom:** Scroll to zoom in/out on the canvas; **Fit All** shows all the fragments
- **Rotate and move:** Select a fragment and use the rotate controls, or **R** and **Shift+R**, to turn it a degree at a time; the keyboard arrows move it
- **Background removal:** Adjust the threshold slider to remove parchment/paper background from fragment images, isolating the text
- **Background modes:** Cycle through canvas backgrounds (dark, black, white, checkerboard, parchment, grid) to find the best contrast for your fragments
- **Crop:** Trim away empty margins from a fragment image
- **Flip:** Mirror a fragment horizontally or vertically
- **Folio navigation:** Use Previous/Next page controls to switch between recto and verso, or navigate to other folios of the same manuscript

**Layer Controls:**
- **Bring Forward / Send Backward:** When fragments overlap, use these controls to change the stacking order so you can position fragments on top of or behind each other

''' + _puzzle_sizes('en') + '''**Fragment Selector:**
- Use the combobox above the canvas to select a loaded fragment; the **Browse** button opens that fragment in the Browse by Shelfmark page

**Saving & Loading:**
- Click the **Save** button (💾) to save the current arrangement as a join document with a title and optional notes
- After the first save, changes are auto-saved as you move, rotate, or resize fragments
- Click the **Open** button (📂) to browse your saved joins; each entry shows a thumbnail preview
- Select a saved join to load it back onto the canvas

**Export:**
- Click the **Export PNG** button (🖼️) to download a composite PNG of all fragments as arranged on the canvas
- The exported image includes a metadata banner listing all fragment shelfmarks

**Recto/Verso:**
- The Flip Puzzle button mirrors the entire canvas arrangement and navigates each fragment to its verso (or recto), so you can examine the reverse side of a reconstructed join
        ''').style('color: var(--text-secondary);')

    # === Community Publishing ===
    _community_card = ui.card().classes('w-full p-6')
    _community_card.set_visibility(WEB_PUZZLE_ENABLED)
    with _community_card:
        ui.element('a').props(f'name="help-community-publish"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('publish').classes('text-2xl text-primary')
            h2('Community Publishing', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
Share your puzzle join reconstructions with the research community and browse joins published by other scholars.

**Publishing a Join:**
- After saving a puzzle join, click the **Publish** button (📤) in the toolbar
- When published, the button turns green and a share link dialog appears with a **Copy** button so you can send the link to colleagues
- Your arrangement is uploaded as a composite image along with metadata (title, notes, fragment list)

**Unpublishing:**
- Click the green Publish button again to remove your join from the community feed
- Deleting a local join document also automatically removes it from the community if it was published

**Browsing Published Joins:**
- **Joins** on the **Community** page shows the published puzzles of all users, each with its picture, notes and shelfmarks
- Click a puzzle to open it in the Fragment Puzzle; a copy of your own is made only when you press **Save**, and the published one does not change

**The rest of the Community page:**
- **Findings** and **Questions**: press **Share a finding** or **Ask a question**, choose the manuscript, and write. Or start where you are reading: **Comment or ask**, beside the text in Browse, in a search result and in Parallels Search, and in the Joins Lab and the Fragment Puzzle, asks the other readers or shares a finding with the manuscript already filled in (from the Joins Lab with the fragments you marked as fitting, from the puzzle with all that lie on it). Each has a page of its own, with a link to send, a citation to copy, and the answers under it. **Helpful** tells the writer that the post helped you, and the more readers it helped, the higher it stands in the list. A question or a finding about a manuscript is also named on its page in Browse
- **Corrected readings**: what each reader changed in the automatic reading. Taken out words are struck through in red and the new ones are green; **Side by side** shows the two readings in full, with a pale mark on the words that differ. **Mark the changes** takes the marks off and puts them back
- **Joins** and **Notes** come from the Joins Lab and from the comments on manuscript pages
- **Mine** (when you are signed in): the answers you received, the corrections of yours that were reviewed, and everything you added

**Community Puzzle Joins Panel:**
- When browsing a manuscript, a panel shows any published joins that contain that fragment
- This helps you discover existing reconstructions relevant to the manuscript you are studying
        ''').style('color: var(--text-secondary);')

    # === Browse by Shelfmark ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-browse"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('menu_book').classes('text-2xl text-primary')
            h2('Browse by Shelfmark', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
This page enables convenient continuous reading of a full manuscript, synchronized with source images. The page itself is headed **Browse Manuscripts**.

**Loading a Manuscript:** Enter a **Shelfmark** in the search box. The search is flexible and ignores spaces/punctuation (e.g., `TS NS 13 15` finds `T-S NS 13.15`).

**Features:**
- **Images:** An image viewer displays the manuscript page. You can zoom, rotate, and view in full screen. To straighten a tilted fragment, open **Image adjustments** and drag the rotation slider (or use the arrow keys, one degree at a time)
- **Page Navigation:** Use the arrows or page dropdown to navigate between pages
- **Moving between results:** A manuscript opened from Search or from Parallels Search shows a bar above it: the arrows go to the previous or next result (from Parallels Search also to the previous or next shelfmark), the count opens the list of results, with a link back to them at its top
- **Reading mode:** the **Reading mode** button in the shelfmark's green card, or **F**, fills the screen with the image and the text side by side, under one bar: the page, the results' arrows, the version, the dictionaries' switch, Copy Link and Exit. On a phone the bar's switch shows the image or the text. **Esc** leaves it
- **All pages:** Click to display all manuscript pages in one long scrollable view; **One page** returns to a single page
- **Parallels Search:** Search for parallels to the current page's text
- **Ktiv:** Opens the manuscript in the National Library of Israel's online catalog
- **Edit & Comment:** Submit corrections or add scholarly comments for the benefit of the entire research community, or for yourself (requires login)
- **PGP Info:** If Princeton Geniza Project data is available, an information panel is displayed with transcriptions, description, tags, and dating (see [PGP Data](#help-pgp) above)
- **Volume Selector:** Manuscripts with multiple microfilm scans (~1.5% of the collection) show a volume dropdown. Each volume shows its own images and transcription, and page navigation stays within the chosen volume
''' + _word_places_bullet('en') + _measuring_bullets('en') + _dictionary_bullets('en')).style('color: var(--text-secondary);')

    # === Pick from the shelf (where the shelf tree is served) ===
    _render_shelf_help('en')

    # === Browse by Identification ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-catalog-browse"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('category').classes('text-2xl text-primary')
            h2('Browse by Identification', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
See the manuscripts by what they are, as the scholarly catalogue describes them: by domain, author or work.

**Where to start:** The page opens with subjects, works, authors and unusual manuscripts to choose from, each with how many manuscripts it has. **All the subjects** opens the whole tree of domains, and **Back to your last list** opens the list you left on an earlier visit. When you go to another page of the site and come back in the same tab, you return to your list, at the place where you were; **Start over**, beside the page's title, opens the first page again. You can also type words from the catalogue's description in the card at the top.

**Domain, Author, Work:** On a list, these are in the column beside it. Press a domain to see its manuscripts, and again to let it go; the arrow beside it opens the domains under it. The number is how many manuscripts the domain has. Under the tree, type part of a name to find an author or a work.

**The card over the list** narrows any list. Each button says what it is set to:
- **Catalog description:** the words of the catalogue's description. Exact phrase looks for what you typed as it is. All words, Any of the words and Without the words read each word by itself, or what stands between commas.
- **Library:** only the libraries you mark, or all but those you leave out
- **PGP:** with or without a record in the Princeton Geniza Project
- **Scholarly transcription:** with or without one
- **Manuscript features:** the script, period, size and more

Everything that is on has a tag under them; press a tag to remove it. A red tag leaves manuscripts out.

**The list:** The line over it says how many shelfmarks there are, its arrows turn the pages, and three buttons choose how the list looks: **Image and text**, **Images** (with buttons for smaller and larger images) or **Table**. On each manuscript, **Catalog** and **Bibliography** show its catalogue records and the studies that mention it, with how many there are; the eye opens it in a window, the book opens it in Browse, and the star adds it to a list. One press on a manuscript marks it, and a bar over the list shows what you can do with it: open it in Browse, search in it, add it to a list or to the Puzzle, or export it to Excel. The arrow keys move the mark to the next manuscript or the previous one, Enter opens the window and Space selects. A right click on a manuscript opens a menu with all of these and more: the Puzzle, Joins Lab, a comment, Ktiv, and its link or shelfmark to copy. Press a library or a domain on a manuscript to see only what belongs to it. **Search in these** and **Parallels** search only in the manuscripts of the list; when a filter does not apply there, the button's tooltip says which.

**One after another:** Double-click a manuscript, or press its eye, to look at it in a window, its text and its image side by side. It opens on the image you saw in the list. The band at the top of the window is the list: what it is of, your place in it, the arrows to the next manuscript and the previous one (or the arrow keys), and pictures of the ones around it. The ^ button puts away the pictures and the manuscript's bars, to give more room to the text and the image, and brings them back. The box selects the manuscript shown, and the ones selected are marked in green. Below it is the manuscript itself, with its own page numbers.

**Several at once:** Mark the boxes of the manuscripts you want, or the box over the list for the whole list, all its pages. The selection stays as you turn the pages, choose another domain, or go to Browse and back. A bar over the list then says how many are selected; press the number to see the shelfmark and the title of each, and in which list you selected it, and to unselect one, a whole list or all. The bar also offers what to do with them: **Browse** opens a single manuscript, and **Reading Desk** opens several together; **Go through** shows them one by one in the window, **Search in them** searches the text of these manuscripts only, **To list** and **Puzzle** take them there, and **Excel** gives a file: you choose its name, and it has the details of each manuscript, the beginning of its text, a link that opens it in Browse and, if you like, its bibliography.

**From Browse back to the list:** A manuscript opened from here in Browse has a bar above it with what the list is of. Its arrows go to the previous manuscript of the list and to the next one, its count opens the manuscripts around this one, and **Back to the list** returns to the list at the manuscript you were reading.

On a phone, one press on a manuscript opens it. The Filters button opens the filters; the two searches and the three looks of the list are in the ⋮ menu.

The page's address keeps your choices, so you can save it or share it. Libraries you left out are not in it.
        ''').style('color: var(--text-secondary);')

    if discovery_available():
        _render_computed_identifications_help('en')
        # Methods section (qualitative),
        # placed BELOW the practical card deliberately:
        # the public launch depends on this report being published and
        # it is where each tier's unit and status are recorded, so
        # it has to exist -- but its audience is someone auditing the method,
        # and a first-time reader needs the practical guidance first.
        #
        # This body is its OWN conditional card, never part of the
        # TOC render loop, so it carries this gate rather than inheriting one.
        _render_confidence_section('en', precision, band_counts)

    if atlas_preview_available():
        _render_visual_atlas_help('en')

    # === Lists ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-lists"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('star').classes('text-2xl text-primary')
            h2('My Lists', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
Save important manuscripts to personal lists for later reference.

**Creating Lists:** Click the \u2b50 star icon on any search result, parallel match, or browse page to add it to a list. Create new lists to organize your research by topic, project, or any other criteria.

**Managing Lists:**
- View all your lists on the **My Lists** page (its own heading reads **Personal Lists**)
- Add notes to individual items
- Export lists to Excel format
- Lists sync across devices when logged in

**Projects:** Group related lists into **Projects** for better organization. Each project can have its own color coding.
        ''').style('color: var(--text-secondary);')

    # === Export ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-export"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('download').classes('text-2xl text-primary')
            h2('Exporting Data', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
At any stage, you can export results for external use:

- **📊 Excel (XLSX) — Research workbook:** a 4-sheet citation-ready
  workbook:
  - **Search Results** — your hits with snippet, full text, PGP and
    Printed flags, Domains, and a clickable image link per row
  - **Manuscripts** — one row per unique manuscript with clickable PGP,
    Library Viewer, and GenizahSearch URLs
  - **Bibliography** — one row per bibliography entry, linked to
    Manuscripts by System ID
  - **Credits and Info** — query, search mode, gap setting, timestamp,
    and result count
- **📄 Word (DOCX):** formatted report suitable for academic prose
- **JSON:** programmatic format. The Search Results JSON carries the same
  enrichment fields as the Excel workbook (`has_pgp`, `is_printed`,
  `domains` per item); the Parallels JSON has no `has_pgp`/`is_printed`.
  The public API (see **Public API & AI Tools** below) returns `domains`
  but not `has_pgp`/`is_printed`.

Headers and sheet titles appear in Hebrew or English, matching your UI
language.

**Export locations:**
- **Search Results:** Export buttons above the results table
- **Parallels Results:** Export buttons in the results header
- **Lists:** Export individual lists from the **My Lists** page
        ''').style('color: var(--text-secondary);')

    # === Public API & AI Tools ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-api"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('api').classes('text-2xl text-primary')
            h2('Public API & AI Tools', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
GenizahSearch exposes a public HTTP/JSON API for researchers and AI
tools that need programmatic access to the corpus.

**Endpoints:**
- `POST /api/search` — text search across the corpus
- `GET /api/browse` — fetch transcription, metadata, and image for a
  manuscript
- `POST /api/parallels` — find Genizah manuscripts containing chunks
  matching a long source text

**OpenAPI schema:** [`/api/openapi.json`](/api/openapi.json) describes
the full API.

**Plain pages:** each manuscript's catalogue record is also a plain page in English,
`/manuscript/<system number>` (or `/manuscript?shelfmark=<shelfmark>`), with a page for each
transcribed page and its text. They need no JavaScript and are made for AI assistants;
Browse links to them as "Plain record".

**Cairo Genizah Research skill for Claude:** a ready-to-use
[Claude skill](https://github.com/gershuni/GenizahSearch/tree/master-main/skills/cairo-genizah-research)
drives this API to find candidate witnesses for a phrase, piyyut,
responsum, letter, or composition, returning a tiered ranked list
with browse text, library attribution, and image URLs.

**AI tools page:** the **[AI tools](/ai)** page in the menu lists the ways
currently available to use GenizahSearch from your own AI assistant (such as
ChatGPT, Claude or an MCP client), with setup instructions.
        ''').style('color: var(--text-secondary);')

    # === My Library — Local Documents ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props('name="help-my-library"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('folder_open').classes('text-2xl text-primary')
            h2('My Library — Local Documents', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
In the **[downloadable desktop app](/download)** you can run all the search modes over your own local files too (`.docx`, `.pdf`, `.txt`, `.html`, `.xlsx`, and `.csv`).
        ''').style('color: var(--text-secondary);')

    # === Contact ===
    with ui.card().classes('w-full p-6'):
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('mail').classes('text-2xl text-primary')
            h2('Feedback & Contact', classes='text-xl font-bold', style='color: var(--text-primary);')

        ui.label('For questions, bug reports, or feature requests:').style('color: var(--text-secondary);')
        ui.label('gershuni@gmail.com').classes('text-lg font-mono mt-2')


def _create_hebrew_content(precision=None, band_counts=None):
    """Create the Hebrew help content."""

    # === Table of Contents ===
    with ui.card().classes('w-full p-6'):
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('list').classes('text-2xl text-primary')
            h2('תוכן העניינים', classes='text-xl font-bold', style='color: var(--text-primary);')

        with ui.column().classes('gap-2'):
            toc_items = [
                ('intro', 'הקדמה: איך זה עובד?'),
                ('shortcuts', _SHORTCUTS_HELP['he']['title']),
                ('search', 'חיפוש'),
                ('responsa', 'חיפוש מתקדם'),
                ('filters', 'חיפוש ממוקד ("חפש רק ב...")'),
                ('search-within', 'חיפוש בתוך תוצאות'),
                ('exclude-manuscripts', 'החרגת מספרי מדף מוכרים'),
                ('translations', 'תרגומי קטלוג ומטא-נתונים'),
                ('parallels', 'חיפוש מקבילות'),
                ('joins-lab', 'מעבדת צירופים'),
                ('pgp', 'מידע מפרויקט הגניזה של פרינסטון (PGP)'),
                ('reading-desk', 'שולחן עיון (Reading Desk)'),
                ('browse', 'עיון לפי מספר מדף'),
                ('catalog-browse', 'עיון לפי זיהוי'),
            ]
            toc_items = _with_shelf_entry(toc_items, 'he')
            if discovery_available():
                toc_items.append(('computed-identifications', 'זיהויים מחושבים (בטא)'))
                # Methods section -- see the
                # English half for why there is no loop-level guard.
                toc_items.append(('confidence', _CONFIDENCE_TOC_TITLE['he']))
            if atlas_preview_available():
                toc_items.append(('visual-atlas', 'אטלס הגניזה החזותי'))
            toc_items.extend([
                ('lists', 'הרשימות שלי'),
                ('export', 'ייצוא נתונים'),
                ('api', 'ממשק API ציבורי וכלי AI'),
                ('my-library', 'הספרייה שלי — מסמכים מקומיים'),
            ])
            if WEB_PUZZLE_ENABLED:
                # Their sections follow Reading Desk, so their entries do too.
                _after_desk = [k for k, _ in toc_items].index('reading-desk') + 1
                toc_items.insert(_after_desk, ('puzzle', 'פאזל קטעים'))
                toc_items.insert(_after_desk + 1, ('community-publish', 'פרסום לקהילה'))
            for anchor, title in toc_items:
                if not WEB_PUZZLE_ENABLED and anchor in {'puzzle', 'community-publish'}:
                    continue
                ui.link(f'• {title}', f'#help-{anchor}').classes('text-primary hover:underline').style('direction: rtl;')

    # === Introduction ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-intro"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('info').classes('text-2xl text-primary')
            h2('הקדמה: איך זה עובד?', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
**אתר הגניזה של דיקטה** מאפשר גישה מהירה ומתקדמת לקורפוס התעתיקים של פרויקט "מדרש" (MiDRASH).
הפלטפורמה מבוססת על מנוע חיפוש מהיר (Tantivy) ומשלבת אלגוריתמים ייחודיים לטיפול בחלק משיבושי הקריאה של אלגוריתם הפענוח של פרויקט מדרש.

**דרישת ייחוס:** תעתיקי מדרש משוחררים ברישיון CC-BY-4.0, ופירוש הדבר שניתן להשתמש בהם תוך ייחוס מתאים. לכן אם אתם משתמשים בתעתיקים, אנא תנו קרדיט ל:

> Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., Shmidman, A., Lavee, M., Siew, T., Raziel Kretzmer, V., Vasyutinsky Shapira, D., Olszowy-Schlanger, J., & Gila, Y. (2025). MiDRASH Automatic Transcriptions of the Cairo Geniza Fragments [Data set]. Zenodo.
> https://doi.org/10.5281/zenodo.17734473
{reading}
האתר מושך מידע ותמונות מ:
- **הספרייה הלאומית של ישראל**
- **ספריית הבודליאנה** באוקספורד
- **ספריית אוניברסיטת קיימברידג'**

*הערה:* חלק משרתי הספריות עשויים לחסום גישה מרשתות שאינן ביתיות (למשל, נקודה חמה מטלפון נייד).

**חדשים באתר?** בעמוד **[התחילו כאן](/start)** שבתפריט תמצאו נקודות פתיחה מודרכות: כתבי יד לעיון, חיפושים מוכנים לניסיון וכניסה לכלי המחקר.
        '''.replace('{reading}', _reading_note('he')), extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    _render_shortcuts_help('he')

    # === Search ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-search"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('search').classes('text-2xl text-primary')
            h2('חיפוש', classes='text-xl font-bold', style='color: var(--text-primary);')

        ui.label('זוהי נקודת הכניסה לחיפוש טקסט חופשי או מטא-נתונים בקורפוס. ניתן להשתמש בקיצורי הדרך המופיעים בסוגריים להלן כדי להגיע ישירות לסוג החיפוש המעניין אתכם. לדוגמה, לחצו על ? ולאחר מכן רווח כדי לעבור לחיפוש וריאנטים.').style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4 w-full')

        ui.element('a').props('name="help-search-modes"')
        h3('מצבי חיפוש', classes='text-lg font-semibold mb-2', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md(_search_modes_help(TRANSLATIONS.__getitem__), extras=['rtl']).style(
            'color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        modes_data = [
            ('מדויק (=)', 'מוצא רק את המילה או את רצף המילים בדיוק לפי הטקסט הנתון (כלומר בלי להתחשב בשגיאות או בחילופי כתיב). לחיפוש עם פערים בין המילים יש למלא את התיבה "מרווח" במספר הרצוי (עד 10).'),
            ('וריאנטים (?)', 'מתחשב בחילופי אותיות נפוצים בטקסטים אלו (למשל: ד/ר, ה/ח, ו/י). בחרו רמה: **בסיסי**, **מורחב** או **מרבי** — רמה גבוהה יותר מרחיבה את התוצאות אך איטית יותר ותביא תוצאות לא רלוונטיות רבות יותר. **מס\' שינויים** קובע כמה אותיות בכל מילה אפשר להחליף (×1, ×2 או ×3); לכל רמה ערך משלה (ברירת מחדל: ×1 בבסיסי, ×2 במורחב ובמרבי). בהגדרות, תחת חיפוש > הגדרות וריאנטים, אפשר להחליף את כפתורי הרמה בסרגל בחירה. או בחרו **מקורב**, אחרי הרמות, כדי למצוא כתיב קרוב במקום זאת.'),
            ('מתקדם (&)', 'לשעבר פרויקט השו"ת. חיפוש בתחביר בסגנון החיפוש המתקדם של פרויקט השו"ת של אוניברסיטת בר-אילן, עם הרחבת תחיליות/סיומות, תווים כלליים, חלופות כתיב ומרווחים. כולל גם בונה שאילתות טבלאי נוח וגמיש. מוכר למשתמשי פרויקט השו"ת; קל ללמוד גם למי שלא מכיר. ראו [חיפוש מתקדם](#help-responsa) להלן. האפשרות **ביטוי רגולרי** שבו, ליד **סטנדרטי**, מחפשת בביטוי רגולרי במקום זאת: ראו [ביטויים רגולריים](#help-regex).'),
            ('מקורב (~)', 'נבחר במצב וריאנטים, אחרי שלוש הרמות; הסימן ~ עדיין בוחר בו. מוצא כתיב קרוב, שימושי לשגיאות פענוח: מילים שלמות השונות מהמילה המבוקשת באות אחת (בשתיים במילים של 5 אותיות ומעלה) — אות שנוספה, נשמטה או הוחלפה, או שתי אותיות סמוכות שהתחלפו. במילה של אות אחת או שתיים החיפוש נעשה במקום זאת בחילופי הכתיב של וריאנטים בדרגה **מרבי**.'),
            ('כותרת ($)', 'חיפוש בתוך כותרות הקטלוג של חיבורים. עם חיפוש מקורב, המילים יכולות להופיע בכל מקום בכותרת ובכל סדר, בכתיב מלא או חסר.'),
            ('מספר מדף (#)', 'חיפוש מהיר של מספרי מדף (למשל: "T-S NS 13.15").'),
            ('תגיות PGP', 'עיון לפי נושאים בכתבי יד שקוטלגו על ידי פרויקט הגניזה של פרינסטון (Princeton Geniza Project). ראו [מידע PGP](#help-pgp) להלן.'),
        ]
        modes_data = _with_catalog_mode(modes_data, 'he')

        with ui.column().classes('gap-3 mb-4 w-full'):
            for mode, desc in modes_data:
                with ui.row().classes('gap-2 w-full').style('direction: rtl;'):
                    ui.label(f'• {mode}:').classes('font-bold min-w-40').style('color: var(--primary-700);')
                    _md(desc).style('color: var(--text-secondary);')

        _md('''
כפתור **היסטוריית חיפוש** (סמל השעון) שליד כפתור **חפש** מציג את החיפושים האחרונים שלכם. לחיצה על אחד מהם משחזרת את השאילתה כולל כל מאפייניה, ואז מריצה את החיפוש מחדש.

ב**הגדרות** אפשר לבחור במה חיפוש חדש נפתח: מצב החיפוש והתעתיקים שבהם מחפשים.

**מבט מהיר**, מהכפתור שבתוצאה, מציג את התמונה והטקסט של העמוד מעל התוצאות, ונשאר פתוח גם בזמן שהחיפוש עדיין רץ. מקשי החצים עוברים לתוצאה הבאה או הקודמת, **Shift** וחץ לעמוד הבא או הקודם; **F** מפעיל ומבטל מסך מלא, ו-**Enter** פותח את העמוד בעיון, עם סרגל התוצאות האחרות של החיפוש ודרך חזרה למבט המהיר.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        _md('''
אחרי חיפוש, הסינונים מופיעים כתגיות ליד מספר התוצאות: **תחומים**, **דפוסים**, **PGP**, **תעתיקים מדעיים** והסינון לפי ספרייה. לחיצה על תגית פותחת תפריט קצר, ולצד כל אפשרות מספר התוצאות שהיא משאירה; תגית פעילה מוצגת מלאה. ב**תעתיקים מדעיים**, **תעתיק מדעי** מציג רק את התוצאות שלעמוד שלהן יש תעתיק מדעי — מהדורת FGP או PGP בבורר הגרסאות של העמוד — ו**ללא תעתיק מדעי** רק את אלה שלעמוד שלהן אין, כדי למצוא עמודים שעדיין לא נערכו. אחרי חיפוש שכלל את התעתיקים המדעיים או את התרגומים, **מקורות ההתאמה** מציג רק את התוצאות שנמצאה בהן התאמה בסוג טקסט אחד — בתעתיק האוטומטי, בתעתיק מדעי או בתרגום — בלי קשר למה שיש עוד בעמוד; **תעתיקים מדעיים**, לעומת זאת, שואל אם יש לעמוד מהדורה, בלי קשר למקום שבו נמצאה ההתאמה. סינוני התוצאות נשארים פעילים גם בחיפוש הבא: כל עוד אחד מהם פעיל, **נקה סינונים** שליד מספר התוצאות מבטל את כולם.

גם התגים הצבעוניים שעל תוצאה — הספרייה, **PGP**, סימן התעתיק המדעי, התחומים ו**דפוס** — פותחים תפריט: הצגת התוצאות האלה בלבד, הסתרתן, או פתיחתן ב**עיון לפי זיהוי** (פרט ל**דפוס**).
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        if _editions_served():
            h3('תעתיקים מדעיים בחיפוש', classes='text-lg font-semibold mb-2 mt-2',
               style='color: var(--text-primary); direction: rtl; text-align: right;')
            _md('''
ליד **מצב**, **תעתיקים** קובע במה מחפשים: **הכל** — בתעתיקים האוטומטיים, בתעתיקים המדעיים ובתרגומיהם יחד (ברירת המחדל), **מדעיים** — בתעתיקים המדעיים בלבד, **מדעיים ותרגומים** — בתעתיקים המדעיים ובתרגומיהם, **תרגומים בלבד**, או **אוטומטיים בלבד** — בתעתיקים האוטומטיים בלבד. התעתיקים המדעיים הם המהדורות של פרויקט הגניזה של פרידברג (FGP) ושל פרויקט הגניזה של פרינסטון (PGP); גם התרגומים הם שלהם, רובם לאנגלית או לעברית בת ימינו. הבחירה מתחילה ב**הכל** בכל ביקור חדש, ומודגשת כשנבחרה אפשרות אחרת; חיפוש באפשרות אחרת שלא מצא דבר מציע את שאר האפשרויות (ואת הקטלוג, כשהמילים נמצאות בו).

שאילתה באותיות לטיניות מחפשים כפי שהוקלדה, כמו כל שאילתה אחרת, בתעתיקים ובתרגומים שבחירת **תעתיקים** קוראת; כשאינה מוצאת דבר, הדף מציע קודם את הקטלוג, ומציין בכמה מספרי מדף רשומות הקטלוג מכילות את המילים. מילים באנגלית נמצאות בין שנכתבו באותיות גדולות ובין שבקטנות. התאמה בתרגום מכונה *תרגום אנגלי* או *תרגום עברי*, יחד עם שם המתרגם; היא אינה באה במקום הטקסט של עמוד שנמצאה בו התאמה בתעתיק, והיא נפתחת על התרגום כשההתאמה מסומנת בו.

כל עמוד הוא תוצאה אחת. הכרטיס שלה מציין היכן נמצאה ההתאמה — בתעתיק האוטומטי, במהדורת FGP או במהדורת PGP, יחד עם מי שיש לזקוף לזכותו את התעתיק — וכל מהדורה נפתחת כשההתאמה מסומנת בה. כשלא ניתן היה לזהות את העמוד של מהדורה, התוצאה אומרת זאת, והמהדורה מוצגת לצד העמוד שבו נפתח כתב היד. ניקוד וסימנים במהדורה אינם מונעים התאמה: מילה מנוקדת נמצאת לפי כתיבה ללא ניקוד. חיפוש בתוך התוצאות שומר על הבחירה של החיפוש שהוא מצמצם.
            ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        _render_readings_help('he')

        h3('מיקום בטקסט (לאיתור צירופים)', classes='text-lg font-semibold mb-2 mt-2', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
תחת **אפשרויות נוספות** קיים בורר **מיקום בטקסט** — *בכל מקום*, *תחילת הטקסט*, *סוף הטקסט*, *תחילת שורות* או *סוף שורות* — הפועל ב**כל מצבי החיפוש**. הוא שימושי במיוחד ל**איתור צירופים** בין קטעים. לדוגמה, אם יש ברשותכם חלק של ביטוי בתחילת קטע קרוע, תוכלו לחפש את החלק השני של הביטוי רק בתחילתם של קטעים, או בסופם של קטעים אם אתם מחפשים את העמוד הקודם בכתב היד. המצב המתקדם מוסיף שליטה עדינה יותר ברמת המילה והשורה (ראו [חיפוש מתקדם](#help-responsa) להלן).

תחת **אפשרויות נוספות** נמצאת גם התיבה **החרג מילים בטקסט**: תוצאות שהטקסט שלהן מכיל אחת מהמילים שתזינו (מופרדות ברווח) יוסתרו. היא קוראת את התעתיק; כדי להשמיט כתבי יד לפי רשומת הקטלוג שלהם, השתמשו ב**תיאור בקטלוג** תחת **חפש רק ב...**.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Advanced Search (formerly Responsa-Style) ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-responsa"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('tune').classes('text-2xl text-primary')
            h2('חיפוש מתקדם', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
*לשעבר פרויקט השו"ת: אותו מצב חיפוש, באותו מקום ברשימה. הסימן הקודם שלו, R ורווח, עדיין פועל.*

מצב זה מציע שתי דרכי חיפוש ברוח פרויקט השו"ת של אוניברסיטת בר-אילן: האחת בתחביר טקסטואלי עם אופרטורים לתחיליות, סיומות, כתיב מלא/חסר ועוד; והשנייה בצורת חיפוש טבלאי אינטואיטיבי, שבפועל בונה את השאילתה עבורכם.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        _md(option_help.help_markdown(option_help.RESPONSA, option_help.WEB, TRANSLATIONS.__getitem__),
            extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        _md('''
**הפעלה:** בחרו **מתקדם** מתפריט מצב החיפוש, או הקלידו `&` ואחריו רווח בתחילת השאילתה (גם `R` ורווח, הסימן הקודם, עדיין פועל).
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        h3('תחביר', classes='text-lg font-semibold mb-2', style='color: var(--text-primary); direction: rtl; text-align: right;')

        syntax_data = [
            ('#מילה', 'תחיליות (24 צורות: ו, ה, ב, כ, ל, מ, ש + צירופים)', '#שלום \u2190 ושלום, השלום, בשלום...'),
            ('מילה#', 'סיומות (25 צורות: י, ו, ם, ן, ה, ך, כם, כן...)', 'שלום# \u2190 שלומם, שלומו, שלומך...'),
            ('#מילה#', 'תחיליות + סיומות יחד (כל 600 הצירופים)', '#שלום# \u2190 כל הצירופים'),
            ('מילה*', 'אותיות כלשהן אחרי המילה, או בלי אותיות','שלום* \u2190 שלום, שלומות, שלומנו...'),
            ('מי*לה', 'אותיות כלשהן בתוך המילה, או בלי אותיות, בכמה כוכביות שתרצו','כ*נים \u2190 כהנים, כוהנים, כנים...'),
            ('*מילה', 'אותיות כלשהן לפני המילה, או בלי אותיות','*נים \u2190 כהנים, בנים, נים...'),
            ('%מילה', 'כתיב מלא/חסר (הוספת/הסרת ו/י)', '%שלום \u2190 שלום, שלם'),
            ('(א/ב)', 'חלופות (אחת מהן)','(שלום/שלומות)'),
            ('[N]', 'מרווח של N מילים', 'ראובן [3] שמעון'),
            ('[|N]', 'מרווח של N שורות','ראובן [|2] שמעון'),
        ]

        # Render as a compact table
        with ui.element('table').classes('w-full mb-4').style('border-collapse: collapse; direction: rtl; text-align: right;'):
            with ui.element('thead'):
                with ui.element('tr'):
                    for header in ['סימן', 'משמעות', 'דוגמה']:
                        with ui.element('th').style('padding: 6px 10px; border-bottom: 2px solid var(--primary-300); color: var(--text-primary); text-align: right;'):
                            ui.label(header).classes('font-bold text-sm')
            with ui.element('tbody'):
                for syntax, meaning, example in syntax_data:
                    with ui.element('tr').style('border-bottom: 1px solid var(--border-color, #e0e0e0);'):
                        # Each cell takes its direction from its own text (dir=auto), as the search
                        # box shows it. In a left-to-right cell "#מילה" read as "מילה#", so every prefix
                        # looked like a suffix to a Hebrew reader.
                        with ui.element('td').style('padding: 4px 10px; text-align: right; white-space: nowrap;'):
                            ui.label(syntax).classes('font-mono font-bold text-sm').style('color: var(--primary-700);').props('dir=auto')
                        with ui.element('td').style('padding: 4px 10px; color: var(--text-secondary);'):
                            ui.label(meaning).classes('text-sm')
                        with ui.element('td').style('padding: 4px 10px; text-align: right; color: var(--text-tertiary, #888);'):
                            ui.label(example).classes('text-sm font-mono').props('dir=auto')

        _md('ניתן לשלב סימנים, למשל `#%מילה*` = תחיליות + כתיב מלא/חסר + תו כללי בסוף.', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-2')

        _md('*מילים שלמות:* כל מילה בשאילתה מחפשת מילה שלמה, גם הראשונה והאחרונה: `כהנים גדול` אינו מוצא `כהנים גדולים`. סוגריים בתוך מילה בטקסט אינם מפריעים: `שלום` מוצא `של[ו]ם`.', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-2')

        _md('*כוכביות:* `*` מייצגת כל רצף אותיות בתוך מילה אחת, גם רצף ריק — לעולם לא רווח, ספרה או סימן פיסוק: `מאמ* קור*` מוצא `מאמתי קורין`, והאפשרויות **וריאנטים** ו**ערבית-יהודית** חלות על האותיות שסביבה. `*` יכולה לעמוד בכל מקום במילה, ובכמה מקומות שתרצו: `*נים *לים` מוצא `כהנים גדולים`, ו-`*כהנ*` מוצא כל מילה שיש בה `כהנ`. `*` לבדה מתאימה לכל מילה: למילה אחת כלשהי השתמשו במרווח, למשל `[1]`. מילה שיש בה רק אות אחת או שתיים מלבד הכוכבית (`כה*`) מתאימה למילים רבות מאוד, ולכן הרשימה עשויה להסתיים ב-"+".', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-2')

        _md('*בין עמודים:* נמצאות גם התאמות שמתחילות בעמוד אחד ונמשכות בעמוד שאחריו בכתב היד. כשחיפוש עם `*` אינו מספיק לבדוק את כולן בזמן סביר, הספירה מסתיימת ב-"+", ושורת התוצאות מציינת מה לא נבדק.', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        h3('אפשרויות משנה', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
- **וריאנטים**: חילופי אותיות בכל המילים, גם בצורות המורחבות
- **ערבית-יהודית**: כל מילה גם עם תווית היידוע הערבית אל- (8 צורות למילה)
- **ריווח גמיש**: התעלמות מרווחים שגויים בתוך מילים — שימושי מאוד בגלל ריבוי הרווחים השגויים בקריאה האוטומטית, אך מאט את החיפוש
- **פער דו-כיווני**: המילים נמצאות גם בסדר הפוך
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        ui.element('a').props('name="help-regex"')   # Regex's "?" opens here
        h3('ביטויים רגולריים', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
**ביטוי רגולרי**, בתחילת שורת החיפוש המתקדם ליד **סטנדרטי**, מחפש בביטוי רגולרי (התחביר של `re` בפייתון), למשתמשים מנוסים. כשהוא נבחר, ארבעת המתגים והחיפוש הטבלאי מוסתרים, וה-**?** שלו מציג את המדריך הקצר הזה. הסימן הקודם, `/` ורווח לפני השאילתה, בוחר בו, וכך גם קישור או חיפוש שמור מלפני כן.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-2')
        _md(option_help.help_markdown(option_help.REGEX, option_help.WEB, TRANSLATIONS.__getitem__),
            extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        ui.element('a').props('name="help-tabular"')   # the builder's "?" opens here
        h3('חיפוש טבלאי', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
1. לחצו על כפתור **חיפוש טבלאי** שבשורה שמתחת לתיבת החיפוש. ממצב אחר הוא עובר לחיפוש המתקדם
2. הוסיפו 2–4 **רכיבים**, כל אחד מייצג מונח חיפוש או קבוצה
3. הזינו **מילה** אחת או יותר לכל רכיב (כמה מילים = חלופות: די באחת מהן)
4. סמנו את **אפשרויות המילה**:תחילית (#), סיומת (#), תו כללי (*), כתיב מלא/חסר (%), שלילה
5. הגדירו את ה**מרחק** בין הרכיבים בתיבות המספרים
6. צפו ב**תצוגה מקדימה חיה** המתעדכנת בזמן אמת
7. לחצו על **חפש** כדי להפעיל את החיפוש
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        _md('*הערה:* כשלשאילתה יש יותר מדי צורות אפשריות של המילים, חלק מהאפשרויות נכבות (וריאנטים, ערבית-יהודית, כתיב מלא וחסר), והדף מציין אילו.', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

        h3('חיפוש לפי מיקום בשורה/טקסט', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
בנוסף לבורר **מיקום בטקסט** הזמין בכל מצב (ראו [חיפוש](#help-search) למעלה), **החיפוש המתקדם** תומך במיקום מדויק **לכל מילה** ו**לכל שורה**:
- **|מילה** — המילה חייבת להופיע ב**תחילת** שורה
- **מילה|** — המילה חייבת להופיע ב**סוף** שורה
- **|** (בין מילים) — **מעבר שורה**: המילים הבאות חייבות להתחיל בשורה חדשה
- **[|N]** — **מרווח של N שורות**: דילוג על N שורות.למשל `ראובן [|2] שמעון` מאתר את *ראובן*, ואת *שמעון* **שתי שורות לאחר מכן**.

אופרטורים אלה אידיאליים ל**איתור צירופים** — ניתן לבנות שאילתה רב-שורתית התואמת לאופן שבו קטע אחד מסתיים ולאופן שבו הקטע המצטרף מתחיל. **בונה השאילתות הטבלאי** מספק ממשק חזותי לבנייתם.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Focused Search ("Search only in...") ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-filters"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('filter_list').classes('text-2xl text-primary')
            h2('חיפוש ממוקד ("חפש רק ב...")', classes='text-xl font-bold', style='color: var(--text-primary); direction: rtl; text-align: right;')

        _md('''
השתמשו בפאנל **"חפש רק ב..."** (זמין בדפי חיפוש ומקבילות) כדי לצמצם תוצאות לפי מאפייני כתב יד לפני החיפוש. כך תוכלו למקד את החיפוש בתת-קבוצה ספציפית של הקורפוס. שימו לב: סינון זה הוא לפי המידע של פרויקט פרידברג לחקר הגניזה (FGP), שאינו מלא ואינו בהכרח מדויק.

**מסננים זמינים:**
- **תחום:** סינון לפי סיווג (כגון תנ"ך, תלמוד, שירה)
- **מחבר:** סינון לפי מחבר מיוחס
- **יצירה:** סינון לפי שם יצירה
- **מאפייני כתב היד:** חלון של מאפיינים מהקטלוג — תקופת העתקה, שפה ואות, כתב ואזור, ניקוד, מספר טורים, מספר שורות, מצב פיזי, חומר, תכונות ונתונים ממוחשבים. בכל רשימה אפשר לבחור "רק אלה" או "הכול חוץ מאלה"; שורות, מידות וחומר יכולים לבוא מהקטלוג, מהמדידה או מאחד מהם. החלון מראה כמה כתבי יד מתאימים לפני שמחילים אותו. אותו חלון נמצא גם בדף **עיון לפי זיהוי**, שמציג את כתבי היד עצמם
- **חומר:** סינון לפי סוג חומר (כתב יד מול דפוס)

**אופן השימוש:**
- פתחו את פאנל **"חפש רק ב..."** המתקפל מעל תוצאות החיפוש
- בחרו מסנן אחד או יותר — מספר כתבי היד מתעדכן בזמן אמת
- מסננים פעילים מופיעים כ**תגיות** ניתנות להסרה מעל התוצאות
- המסננים חלים על כל מצבי החיפוש (מדויק, וריאנטים, מתקדם וכו')
- בדף העיון, תוויות התחום והמחבר פותחות את **עיון לפי זיהוי**, באותו תחום או אצל אותו מחבר

**סינון לפי ספרייה:** אחרי החיפוש, הכפתור **סינון לפי ספרייה** שבשורת התוצאות פותח חלון שבו אפשר לבחור **הצג רק נבחרות** או **הסתר נבחרות**, כלומר להציג רק ספריות מסוימות או להסתיר אותן. למשל, אם תרצו להסתיר תוצאות מספריית RNL, המכילה כתבי יד שלמים שרובם כנראה אינם מן הגניזה הקהירית, תוכלו לעשות זאת כאן. הבחירה נשמרת גם לחיפושים הבאים.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Search Within Results ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-search-within"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('filter_list').classes('text-2xl text-primary')
            h2('חיפוש בתוך תוצאות', classes='text-xl font-bold', style='color: var(--text-primary); direction: rtl; text-align: right;')

        _md('''
לאחר חיפוש, לחצו על **"חפש בתוך התוצאות"** בכותרת התוצאות כדי להגביל את השאילתה הבאה למספרי המדף שנמצאו בתוצאות הנוכחיות. כך ניתן לצמצם תוצאות בהדרגה דרך מספר שלבי חיפוש. המונה שלידו אומר בכמה מספרי מדף מדובר ("133 תוצאות, ב־113 מספרי מדף"): יכולות להיות כמה תוצאות באותו מספר מדף.

**איך זה עובד:**
- חפשו מונח (למשל "חנוכה") — התוצאות מציגות את כל כתבי היד התואמים
- לחצו "חפש בתוך התוצאות" — תג מופיע על שורת החיפוש
- הקלידו מונח שני (למשל "נרות") וחפשו — התוצאות מוגבלות למספרי המדף מהחיפוש הראשון
- פס תגיות מציג את שרשרת הצמצום: [חנוכה] › [נרות]
- לחצו × על תגית כדי להסיר אותה ואת כל השלבים שאחריה
- לחצו "נקה הכל" לחזרה לחיפוש ללא הגבלות

**תיבת סימון "רק תוצאות עם כל המונחים":** כאשר יש שני שלבים או יותר בשרשרת, מופיעה תיבת סימון בפס התגיות. סימון שלה מסנן את התצוגה ומציג רק דפים ממספרי מדף שהופיעו בתוצאות של כל שלב.

**צמצום חוצה מצבים:** ניתן לשלב מצבי חיפוש בחופשיות — למשל חיפוש לפי מספר מדף, ואז צמצום בחיפוש טקסט, ואז צמצום נוסף בחיפוש מתקדם. ההגבלה פועלת תמיד ברמת מספר המדף ללא קשר למצב.

**הערה:** ההגבלה פועלת ברמת כתב היד — אם כתב יד א׳ מכיל "חנוכה" בדף 1 ו"נרות" בדף 5, שני הדפים עשויים להופיע בתוצאות המצומצמות. השתמשו בתיבת הסימון "רק תוצאות עם כל המונחים" כדי לראות רק דפים מכתבי יד שתאמו לכל השאילתות.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Exclude Known Shelfmarks (Hebrew) ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-exclude-manuscripts"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('person_remove').classes('text-2xl text-primary')
            h2('החרגת מספרי מדף מוכרים', classes='text-xl font-bold', style='color: var(--text-primary); direction: rtl; text-align: right;')

        _md('''
לחצו על **"החרג מספרי מדף מוכרים"** בפאנל "חפש רק ב..." (לפני החיפוש) או בפאנל **סנן תוצאות** (אחרי החיפוש) כדי להסתיר מספרי מדף מסוימים מתוצאות החיפוש. שלוש שיטות זמינות:

**הדבקת מספרי מדף:** הלשונית הראשונה — הדביקו רשימת מספרי מדף (אחד בכל שורה). התוכנה תתעלם משורות המתחילות ב-#. לחצו "החל" לאיתור והחרגה.

**מרשימה:** הרחיבו כל רשימה שמורה כדי לראות את מספרי המדף שבה עם תיבות סימון. סמנו רשימות שלמות או פריטים ספציפיים. ניתן לבחור ממספר רשימות בו-זמנית.

**מקובץ:** העלו קובץ TXT (מספר מדף אחד בכל שורה) או CSV (עמודת מספרי מדף מזוהה אוטומטית). דו"ח איתור מציג סטטוס לכל שורה — נמצא, לא נמצא, כפול — לפני ההחלה.

**ניהול החרגות:**
- החרגות פעילות מוצגות כתגיות אדומות בשורת התוצאות, תגית לכל מקור עם כמות מספרי המדף שהיא מסתירה; לחיצה על תגית מנקה את המקור
- קטע מתקפל "מספרי מדף שהוחרגו" בתחתית התוצאות מראה מה הוסתר ולמה
- ההחרגות נשמרות בין חיפושים וניווט בדפים במהלך הביקור באתר
- ייצוא (אקסל/וורד) כולל רק כתבי יד גלויים — פריטים מוחרגים לא מיוצאים
- ההחרגות בלתי תלויות ב"חפש בתוך התוצאות" — הן לא משפיעות זו על זו
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Translations ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-translations"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('translate').classes('text-2xl text-primary')
            h2('תרגומי קטלוג ומטא-נתונים', classes='text-xl font-bold', style='color: var(--text-primary); direction: rtl; text-align: right;')

        _md('''
נתוני קטלוג, כותרות ותיאורים מדעיים זמינים גם בעברית וגם באנגלית, באמצעות [תרגום דיקטה](https://translate.dicta.org.il/).

**הפעלה:** השתמשו במתג שבתחתית סרגל הצד (הוא מציג **תרגומים כבויים** או **תרגומים מופעלים**) כדי להציג תיאורים מתורגמים בתוצאות חיפוש, תצוגות עיון ובחלונות הקטלוג.

כאשר מופעל, טקסט מתורגם מופיע עם תג **מתורגם/מקור** לחיץ — לחצו כדי לעבור בין הטקסט המתורגם למקורי.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

        _md('''
> **חשוב:** התרגומים הם כלי עזר ממוחשבים ועלולים להכיל שגיאות, לרבות מונחים שגויים, תוכן שאינו מופיע במקור, או תעתיקים לא עקביים. יש לאמת תמיד מול הטקסט המקורי לצורכי מחקר. אם נתקלתם בתרגום בעייתי, לחצו על סמל הדגל הקטן ליד הטקסט המתורגם כדי לסייע לנו לשפר את האיכות.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right; background: var(--bg-tertiary); border-right: 3px solid var(--warning, #f59e0b); padding: 8px 12px; border-radius: 4px; margin-top: 4px;')

    # === Parallels Search ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-parallels"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('compare_arrows').classes('text-2xl text-primary')
            h2('חיפוש מקבילות', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
כלי זה מיועד לחוקרים המעוניינים למצוא **טקסטים מקבילים** לחיבור ספרותי שלם (כגון פיוט, פירוש מימי הביניים או יצירה נדירה אחרת) בתוך הגניזה, ובכך לאתר עדי נוסח נוספים – ישירים ועקיפים.

בגרסאות קודמות של התוכנה למחשב נקרא כלי זה "חיפוש חיבורים".
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        if passage_available():
            ui.element('a').props('name="help-search-method"')
            h3('בחירת שיטת חיפוש', classes='text-lg font-semibold mb-2', style='color: var(--text-primary); direction: rtl; text-align: right;')
            _md('''
בדף קיימות שתי שיטות חיפוש, הנבחרות בכפתורי הבחירה שמעל תיבת הטקסט.

**חיפוש ברמת האות הוא ברירת המחדל, והוא המומלץ אלא אם כן דרושה לכם יכולת מסוימת של השנייה.**
            ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-2')
            _md(option_help.help_markdown(option_help.METHOD, option_help.WEB, TRANSLATIONS.__getitem__),
                extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

            h3('איך עובד חיפוש ברמת האות?', classes='text-lg font-semibold mb-2', style='color: var(--text-primary); direction: rtl; text-align: right;')
            _md('''
הטקסט שלכם והמאגר כולו מצומצמים לרצף של אותיות עבריות בלבד: אותיות סופיות מוחלפות לצורתן הרגילה, וכל השאר – ניקוד, טעמים, פיסוק, ספרות, אותיות לועזיות וכל רווח – נשמט. המנוע מחפש אז את הקטעים הארוכים ביותר המשותפים לשני הרצפים.

משום שהוא אינו רואה גבולות מילים, הוא חסין בפני הדברים ששוברים לרוב חיפוש מבוסס-מילים בכתבי יד: סופר שחילק או חיבר מילים אחרת, פענוח שקרא אות אחת בטעות, או שבירת שורה באמצע מילה.

שלוש הגדרות קובעות את התוצאה:
            ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-2')
            ui.element('a').props('name="help-letter-level-options"')
            _md(option_help.help_markdown(option_help.LETTER_LEVEL, option_help.WEB, TRANSLATIONS.__getitem__),
                extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-2')
            _md('''
**מילות זיהוי.** אפשר לסמן מילה או ביטוי בטקסט שלכם בכוכבית מכל צד, כמו `*השעירים*`. הסימון אינו משנה את החיפוש. מילה מסומנת שנמצאה קרוב למקבילה מוצגת איתה, ובתוצאות אפשר לבחור **הצג רק מקבילות שלידן נמצאה מילת זיהוי**.
            ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        if passage_multi_witness_available():
            h3('חיפוש עם כמה עדי נוסח', classes='text-lg font-semibold mb-2', style='color: var(--text-primary); direction: rtl; text-align: right;')
            _md('''
אם בידכם כמה עדי נוסח של אותו חיבור, פאנל **עדים** מאפשר לחפש בכולם בבת אחת וממזג את התוצאות לרשימה אחת.

כל עד נוסח נשלח לחיפוש **בנפרד**, והרשימות ממוזגות לפי דירוג. הם לעולם אינם מחוברים לשאילתה ארוכה אחת – מדידות מראות שחיבור כזה מוצא *פחות* מעד הנוסח הטוב ביותר לבדו, משום שלכל חיפוש תקציב קבוע, ושאילתה ארוכה מפזרת אותו דק מדי.

**הוספת עדי נוסח** – הדביקו אותם בלחצן **הוספת עד נוסח** (סמנו את תיבת הסימון אם ההדבקה מכילה כמה עדים המופרדים בשורות ריקות, והם יפוצלו), או סמנו תוצאות שכבר בידכם ולחצו **חפש גם עם אלו**. **הרחבה אוטומטית** חוזרת על פעולה זו עבורכם על פני כמה סבבים.

**המחיר.** ההיקף גדל וראש הרשימה נעשה רועש יותר: נמצאים יותר כתבי יד, אך חלק גדול יותר מהעמוד הראשון אינו רלוונטי. בורר המיון מאפשר לסדר מחדש לפי ציון משולב, לפי ההתאמה הטובה ביותר, או לפי מספר עדי הנוסח המצביעים על כל כתב יד – האחרון הוא לעיתים הדרך המהירה ביותר לראות אילו תוצאות מבוססות היטב.

**איכות עדי הנוסח משתנה מאוד.** בקבוצה שנמדדה של עשרה עדי נוסח, שישה לא מצאו דבר והוסיפו אלפי שורות רעש, בעוד שהטוב ביותר מצא תשע עשרה מקבילות אמיתיות. ליד כל עד נוסח מוצג כמה תוצאות תרם, והסרתו מסירה את שורותיו איתו.
            ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        h3('איך עובד חיפוש מקטעים?', classes='text-lg font-semibold mb-2', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
בניגוד לחיפוש רגיל, המנוע **לא** מחפש את הטקסט כולו כמקשה אחת. התהליך מתבצע כך:

1. **חלוקה למקטעים:** התוכנה מחלקת את טקסט המקור שלכם למקטעים קטנים בני N מילים כל אחד.
2. **חיפוש פרטני:** כל מקטע נשלח לחיפוש בנפרד במאגר הגניזה.
3. **ציון:** אם מקטע נמצא בכתב יד, הוא מקבל ציון לפי איכות ההתאמה.
4. **צבירה:** בסוף התהליך, התוכנה **מקבצת** את התוצאות – אם כתב יד מכיל מקטעים רבים שנמצאו, הוא יקבל ציון גבוה ויופיע בראש הרשימה.

ניתן לחפש גם במצב מעבדה, על פי אלגוריתם מבוסס על **שיטת הטביעות של שמידמן-קופל-פורת**, אשר מקודדת מילים עבריות ל"טביעות" מנורמלות המאפשרות התאמה למרות שינויי כתיב הנפוצים בכתבי יד מימי הביניים.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        ui.element('a').props('name="help-chunk-options"')
        h3('פרמטרים חשובים', classes='text-lg font-semibold mb-2', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
אלו שייכים ל**חיפוש מקטעים** ולמצב מעבדה. לחיפוש ברמת האות שלוש הגדרות משלו, המתוארים למעלה.

''' + option_help.help_markdown(option_help.CHUNK, option_help.WEB, TRANSLATIONS.__getitem__),
            extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-2')
        ui.element('a').props('name="help-lab"')
        _md(option_help.help_markdown(('lab_mode',), option_help.WEB, TRANSLATIONS.__getitem__),
            extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        h3('סינון מקורות ידועים', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
תכונה חזקה ומומלצת להפחתת רעש בתוצאות. אם טקסט המקור שלכם מצטט פסוקי תנ"ך, משנה, תלמוד או טקסטים ידועים אחרים, תוכלו **לטעון מקורות אלה** כך שהתאמות שנמצאו בהם יסוננו בנפרד.

**כיצד להשתמש:**
1. הרחיבו את הפאנל **"טקסט סינון (הסרת מקורות ידועים)"**
2. לחצו על **תנ"ך**, **משנה** או **תלמוד** לטעינת מקורות סטנדרטיים מספריא
3. או לחצו על **עוד מקורות...** לעיון בספריית ספריא המלאה
4. או לחצו על **חפש בספריא** לטעינת כל טקסט לפי הפניה (למשל: "רש"י על בראשית א")
5. או לחצו על **הוסף טקסט מותאם** להדבקת טקסט ייחוס משלכם

התאמות שנמצאו בטקסטי הסינון מופיעות בקטע **"תוצאות שהוחרגו"** נפרד, כך שתוכלו להתמקד במקבילות חדשות. הטקסטים ייטענו אוטומטית גם בחיפוש הבא, עד שתסירו אותם.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        ui.element('a').props('name="help-cross-paragraph"')
        h3('חיפוש חוצה-פסקאות', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
כאשר מחפשים מקבילות לטקסט המכיל מעברי פסקה (למשל: פיוט עם בתים, או טקסט עם חלוקה לסעיפים), ניתן להפעיל **חיפוש חוצה-פסקאות** כדי למצוא באופן ספציפי כתבי יד ששומרים על טקסט החוצה גבולות אלה.

''' + option_help.help_markdown(('paragraph_search',), option_help.WEB, TRANSLATIONS.__getitem__) + '''

**כיצד להשתמש:**
1. הזינו את הטקסט עם מעברי פסקה (או הגדירו מפריד מותאם כמו נקודה או נקודתיים)
2. בחרו מצב **חיפוש פסקאות**
3. תוצאות שחוצות גבולות פסקה מסומנות בסימון מיוחד
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;').classes('mb-4')

        h3('הבנת התוצאות', classes='text-lg font-semibold mb-2 mt-4', style='color: var(--text-primary); direction: rtl; text-align: right;')
        _md('''
התוצאות **מקובצות לפי כתב יד** וממוינות לפי ציון:
- **ציון מקסימלי:** ההתאמה בעלת הציון הגבוה ביותר שנמצאה בכתב היד
- **ציון ממוצע:** ממוצע הציונים של כל ההתאמות בכתב היד

מה שהציון סופר תלוי בשיטה: ב**חיפוש ברמת האות** זהו מספר האותיות המשותפות לשני הטקסטים באותה התאמה, ולכן קטע משותף ארוך יותר מקבל ציון גבוה יותר. ב**חיפוש מקטעים** הוא משקף את איכות המקטע שהותאם. השניים אינם ברי-השוואה זה לזה, ורשימת תוצאות מכילה תמיד ציונים של שיטה אחת בלבד.

לחצו על תוצאה כדי להרחיב ולראות את המקטע מהמקור שלכם לצד הטקסט המקביל מכתב יד הגניזה, עם מילים תואמות **מודגשות** להשוואה קלה.

לאחר קבלת התוצאות, הכפתור **סינון לפי ספרייה** מאפשר לבחור **הצג רק נבחרות** או **הסתר נבחרות** מן הספריות. הבחירה נשמרת גם לחיפושים הבאים.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Joins Lab (מעבדת צירופים) ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-joins-lab"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('join_inner').classes('text-2xl text-primary')
            h2('מעבדת צירופים', classes='text-xl font-bold', style='color: var(--text-primary);')

        for title, text in joins_lab_help('he'):
            if title:
                h3(title, classes='text-lg font-semibold mb-2 mt-4',
                   style='color: var(--text-primary); direction: rtl; text-align: right;')
            _md(text, extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === PGP Information ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-pgp"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('school').classes('text-2xl text-primary')
            h2('מידע מפרויקט הגניזה של פרינסטון (PGP)', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
המערכת משלבת נתונים מפרויקט הגניזה של פרינסטון (Princeton Geniza Project) — מאגר מחקרי הכולל כ-36,000 מסמכים מקוטלגים עם תעתיקים, תרגומים, תיאורים ותיוג נושאי מפורט.

**תג PGP בתוצאות חיפוש**

כתבי יד שקיים עליהם מידע מפרויקט הגניזה של פרינסטון מסומנים בתג ירוק "PGP" בתוצאות החיפוש, כך שתוכלו לזהות במהירות כתבי יד עם תעתיקים ומידע מחקרי נוסף.

**מידע PGP בעיון לפי מספר מדף**

כאשר לכתב יד קיים מידע מפרויקט הגניזה של פרינסטון, מוצג פאנל מידע הכולל:
- **סוג מסמך** ושפות (למשל: מכתב, ערבית-יהודית)
- **תגיות נושא** — לחיצה על תגית מעבירה לחיפוש כל כתבי היד באותו נושא
- **תיאור** מחקרי באנגלית (עם אפשרות תרגום)
- **תיארוך** (כולל נימוק אם קיים)
- **קישור ל-PGP** לצפייה במסמך המקורי באתר פרינסטון

**תעתיקים ותרגומים**

כשקיימים תעתיקים או תרגומים של חוקרים מפרויקט הגניזה של פרינסטון, הם זמינים בבורר הגרסאות לצד התעתיק האוטומטי. המערכת מעדיפה אוטומטית תעתיק PGP (אם קיים) על פני הקריאה האוטומטית.

**חיפוש לפי תגיות**

בחרו מצב **תגיות PGP** מתפריט מצבי החיפוש כדי לעיין בכתבי יד לפי נושא. התגיות מאורגנות בקטגוריות (סוגי מסמכים, משפט וחברה, רפואה, סחר ומסעות ועוד) ומוצגות בתפריט נפתח עם תרגום לעברית.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Reading Desk ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-reading-desk"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('auto_stories').classes('text-2xl text-primary')
            h2('שולחן עיון (Reading Desk)', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
כמה כתבי יד פתוחים יחד: הטקסטים שלהם זה מתחת לזה, והתמונות שלהם לצדם. אלה יכולים להיות הקטעים של מסמך אחד, או כל כתבי יד שתרצו להשוות.

**פתיחה:** בעמוד **עיון לפי מספר מדף** לחצו על **שולחן עיון** שמעל הטקסט. השולחן נפתח עם כתב היד המוצג. אפשר לפתוח אותו גם מרשימה, מהמדף ומהצירופים של כתב יד, עם כל כתבי היד שלהם יחד.

**הוספה:** הקלידו מספר מדף בתיבה שמעל השולחן, או לחצו על **בחירה מהמדף** או על **הוסף מרשימה**.

**הטקסט:** לכל כתב יד יש בורר גרסאות משלו. כשכל הקטעים שייכים למסמך PGP אחד, המהדורה שלו מוצגת פעם אחת, למסמך כולו; **לפי קטע** מחזיר טקסט לכל קטע.

**התמונות:** **תמונה אחת** מציגה תמונה גדולה לצד פס של תמונות קטנות. **כל התמונות** מציגה אותן זו מתחת לזו, והטקסט עובר איתן כשגוללים. **תמונות פאזל**, כשיש שני כתבי יד או יותר, מציגה את הפאזלים השמורים של הקטעים האלה.

החיצים שליד שם כתב היד מעבירים אותו למעלה או למטה בשולחן, וה-\u2715 מסיר אותו. **פתח בפאזל** פותח את פאזל הקטעים עם כתבי היד שבשולחן, ו**חזרה לתצוגת עמוד** סוגר את השולחן.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Fragment Puzzle ===
    _puzzle_card = ui.card().classes('w-full p-6')
    _puzzle_card.set_visibility(WEB_PUZZLE_ENABLED)
    with _puzzle_card:
        ui.element('a').props(f'name="help-puzzle"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('extension').classes('text-2xl text-primary')
            h2('פאזל קטעים', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
קנבס חזותי לסידור תמונות קטעי כתבי יד זה לצד זה, לשחזור צירופים פיזיים בין קטעי גניזה.

**הוספת קטעים:**
- הקלידו מספר מדף בתיבת הקלט ולחצו Enter או על כפתור ההוספה
- מרשימה אישית: פתחו את תפריט **הרשימות** ובחרו קטעים להוספה
- מצירופים ידועים: כשקיימים צירופי PGP או פרידברג לקטע מסוים, לחצו על כפתור הצירופים כדי לטעון את כל הקטעים הקשורים בבת אחת

**פקדי הקנבס:**
- **זום:** גלילה להגדלה/הקטנה; **התאם הכל** מציג את כל הקטעים
- **סיבוב והזזה:** בחרו קטע והשתמשו בפקדי הסיבוב, או במקשים **R** ו-**Shift+R**, כדי לסובב אותו מעלה אחר מעלה; מקשי החצים מזיזים אותו
- **הסרת רקע:** כוונו את מחוון הסף להסרת רקע הקלף/נייר מתמונות הקטעים, לבידוד הטקסט
- **מצבי רקע:** מעבר בין רקעי קנבס (כהה, שחור, לבן, משובץ, קלף, רשת) למציאת הניגודיות האופטימלית
- **חיתוך:** חיתוך שוליים ריקים מתמונת קטע
- **היפוך:** שיקוף קטע אופקית או אנכית
- **ניווט בדפים:** השתמשו בפקדי עמוד קודם/הבא למעבר בין רקטו וורסו, או לניווט לדפים אחרים של אותו כתב יד

**שכבות:**
- **הבא קדימה / העבר אחורה:** כשקטעים חופפים, השתמשו בפקדים אלה לשינוי סדר השכבות כדי למקם קטעים מעל או מתחת לאחרים

''' + _puzzle_sizes('he') + '''**בורר קטעים:**
- השתמשו בתיבת הבחירה מעל הקנבס לבחירת קטע טעון; כפתור **עיון** פותח את הקטע בעמוד עיון לפי מספר מדף

**שמירה וטעינה:**
- לחצו על כפתור **שמירה** (💾) לשמירת הסידור הנוכחי כמסמך צירוף עם כותרת והערות
- לאחר השמירה הראשונה, שינויים נשמרים אוטומטית בכל הזזה, סיבוב או שינוי גודל
- לחצו על כפתור **פתיחה** (📂) לעיון בצירופים שמורים; כל רשומה מציגה תמונה ממוזערת
- בחרו צירוף שמור כדי לטעון אותו חזרה לקנבס

**ייצוא:**
- לחצו על כפתור **ייצוא PNG** (🖼️) להורדת תמונת PNG מורכבת של כל הקטעים כפי שסודרו על הקנבס
- התמונה המיוצאת כוללת באנר מטא-נתונים עם רשימת מספרי המדף של כל הקטעים

**רקטו/ורסו:**
- כפתור הפיכת הפאזל משקף את כל סידור הקנבס ומנווט כל קטע לצד ורסו (או רקטו), כדי שתוכלו לבחון את הצד ההפוך של צירוף משוחזר
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Community Publishing ===
    _community_card = ui.card().classes('w-full p-6')
    _community_card.set_visibility(WEB_PUZZLE_ENABLED)
    with _community_card:
        ui.element('a').props(f'name="help-community-publish"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('publish').classes('text-2xl text-primary')
            h2('פרסום לקהילה', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
שתפו את שחזורי הצירופים שלכם עם קהילת החוקרים ועיינו בצירופים שפורסמו על ידי חוקרים אחרים.

**פרסום צירוף:**
- לאחר שמירת צירוף בפאזל, לחצו על כפתור **פרסום** (📤) בסרגל הכלים
- לאחר הפרסום, הכפתור הופך לירוק ומופיע דיאלוג שיתוף קישור עם כפתור **העתקה** לשליחה לעמיתים
- הסידור שלכם מועלה כתמונה מורכבת יחד עם מטא-נתונים (כותרת, הערות, רשימת קטעים)

**ביטול פרסום:**
- לחצו שוב על כפתור הפרסום הירוק כדי להסיר את הצירוף מהקהילה
- מחיקת מסמך צירוף מקומי מסירה אותו אוטומטית גם מהקהילה אם היה מפורסם

**עיון בצירופים שהתפרסמו:**
- **צירופים** בעמוד **קהילה** מציג את הפאזלים שפרסמו כל המשתמשים, כל אחד עם תמונתו, הערותיו ומספרי המדף שלו
- לחצו על פאזל כדי לפתוח אותו בפאזל הקטעים; עותק משלכם נוצר רק בלחיצה על **שמור**, והפאזל שפורסם אינו משתנה

**שאר עמוד הקהילה:**
- **תגליות** ו**שאלות**: לחצו על **שיתוף תגלית** או על **שאלה לקהילה**, בחרו כתב יד וכתבו. אפשר גם להתחיל מן המקום שבו אתם קוראים: **הערה או שאלה**, ליד הטקסט בעיון, בתוצאת חיפוש ובחיפוש מקבילות, וגם במעבדת הצירופים ובפאזל הקטעים, פותח שאלה לקוראים אחרים או שיתוף תגלית, וכתב היד כבר רשום בהם (ממעבדת הצירופים עם הקטעים שסימנתם כמתאימים, ומן הפאזל עם כל הקטעים שעליו). לכל אחת עמוד משלה, עם קישור לשליחה, ציטוט להעתקה והתשובות מתחתיה. **מועיל** אומר לכותב שהרשומה עזרה לכם, וככל שהועילה ליותר קוראים, כך היא עולה ברשימה. שאלה או תגלית על כתב יד מוזכרת גם בעמוד שלו בעיון
- **תיקוני קריאה**: מה שינה כל קורא בקריאה האוטומטית. מילים שהוצאו מסומנות באדום עם קו חוצה, והמילים החדשות בירוק; **זה לצד זה** מציג את שתי הקריאות במלואן, ובהן סימון עדין של המילים השונות. **סימון השינויים** מסיר את הסימון ומחזיר אותו
- **צירופים** ו**הערות** מגיעים ממעבדת הצירופים ומן ההערות שבעמודי כתבי היד
- **שלי** (אחרי התחברות): התשובות שקיבלתם, התיקונים שלכם שנבדקו, וכל מה שהוספתם

**פאנל צירופי קהילה:**
- בעת עיון בכתב יד, מוצג פאנל עם צירופים שהתפרסמו הכוללים את הקטע הנוכחי
- זה מסייע לגלות שחזורים קיימים הרלוונטיים לכתב היד שאתם חוקרים
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Browse by Shelfmark ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-browse"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('menu_book').classes('text-2xl text-primary')
            h2('עיון לפי מספר מדף', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
עמוד זה מאפשר קריאה רציפה ונוחה של כתב יד שלם, בסנכרון עם תמונות המקור. כותרת העמוד עצמו: **דפדוף בכתבי יד**.

**טעינת כתב יד:** הזינו **מספר מדף** בתיבת החיפוש. החיפוש גמיש ומתעלם מרווחים/סימני פיסוק (למשל: `TS NS 13 15` מוצא `T-S NS 13.15`).

**תכונות:**
- **תמונות:** מציג התמונות מראה את עמוד כתב היד. ניתן לעשות זום, לסובב, ולצפות במסך מלא. כדי ליישר קטע עקום, פתחו את **כוונון תמונה** וגררו את פס הסיבוב (או השתמשו במקשי החצים, מעלה אחת בכל לחיצה)
- **ניווט בעמודים:** השתמשו בחצים או בתפריט העמודים לניווט בין עמודים
- **מעבר בין תוצאות:** כתב יד שנפתח מהחיפוש או מחיפוש מקבילות מציג מעליו סרגל: החצים עוברים לתוצאה הקודמת או הבאה (ומחיפוש מקבילות גם למספר המדף הקודם או הבא), המונה פותח את רשימת התוצאות, ובראשה קישור לחזרה אליהן
- **מצב קריאה:** הכפתור **מצב קריאה** בכרטיס הירוק של מספר המדף, או **F**, ממלא את המסך בתמונה ובטקסט זה לצד זה, מתחת לסרגל אחד: העמוד, החיצים של התוצאות, הגרסה, מתג המילונים, העתקת הקישור ויציאה. בטלפון המתג שבסרגל מציג את התמונה או את הטקסט. **Esc** יוצא ממנו
- **כל העמודים:** לחצו להצגת כל עמודי כתב היד ברצף אחד לגלילה; לחיצה על **עמוד אחד** מחזירה לעמוד בודד
- **חיפוש מקבילות:** חיפוש מקבילות לטקסט העמוד הנוכחי
- **כתיב (Ktiv):** פתיחת כתב היד באתר "כתיב" של הספרייה הלאומית
- **עריכה והערות:** הגישו תיקונים או הוסיפו הערות מחקריות לטובת כלל קהילת החוקרים, או לעצמכם (דורש התחברות)
- **מידע PGP:** אם קיים מידע מפרויקט הגניזה של פרינסטון, יוצג פאנל מידע עם תעתיקים, תיאור, תגיות ותיארוך (ראו [מידע PGP](#help-pgp) לעיל)
- **בורר כרכים:** בכתבי יד שיש להם כמה סריקות מיקרופילם (כ-1.5% מהאוסף) מופיע תפריט לבחירת כרך. לכל כרך מוצגות התמונות והתעתיק שלו, וניווט העמודים נשאר בתוך הכרך שנבחר
''' + _word_places_bullet('he') + _measuring_bullets('he') + _dictionary_bullets('he'), extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Pick from the shelf (where the shelf tree is served) ===
    _render_shelf_help('he')

    # === Browse by Identification ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-catalog-browse"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('category').classes('text-2xl text-primary')
            h2('עיון לפי זיהוי', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
כתבי היד לפי מה שהם, כפי שהקטלוג המדעי מתאר אותם: לפי תחום, מחבר או חיבור.

**מאיפה מתחילים:** הדף נפתח בתחומים, בחיבורים, במחברים ובכתבי יד מיוחדים שאפשר לבחור מהם, וליד כל אחד מספר כתבי היד שלו. **כל התחומים** פותח את עץ התחומים כולו, ו**חזרה לרשימה האחרונה** פותח את הרשימה שיצאתם ממנה בביקור קודם. כשעוברים לדף אחר באתר וחוזרים באותה לשונית, חוזרים לרשימה, אל המקום שבו הייתם; **התחל מחדש**, ליד כותרת הדף, פותח שוב את הדף הראשון. אפשר גם להקליד מילים מתיאור הקטלוג בכרטיס שבראש הדף.

**תחום, מחבר, חיבור:** ברשימה, אלה נמצאים בטור שלידה. לחיצה על תחום מציגה את כתבי היד שלו, ולחיצה נוספת מבטלת את הבחירה; החץ שלידו פותח את התחומים שתחתיו. המספר הוא מספר כתבי היד בתחום. מתחת לעץ אפשר להקליד חלק משם כדי למצוא מחבר או חיבור.

**הכרטיס שמעל הרשימה** מצמצם כל רשימה. על כל כפתור כתוב מה נבחר בו:
- **תיאור בקטלוג:** המילים שבתיאור הקטלוגי. "ביטוי מדויק" מוצא את מה שהקלדתם כמו שהוא. "כל המילים", "אחת המילים" ו"בלי המילים" מתייחסים לכל מילה בנפרד, או למה שבין הפסיקים.
- **ספרייה:** רק הספריות שסימנתם, או הכול חוץ מהן
- **PGP:** עם רשומה בפרויקט הגניזה של פרינסטון או בלעדיה
- **תעתיק מדעי:** עם תעתיק או בלעדיו
- **מאפייני כתב היד:** סוג הכתב, התקופה, המידות ועוד

לכל מסנן פעיל יש תגית מתחתיהם; לחיצה על התגית מסירה אותו. תגית אדומה מוציאה כתבי יד מהרשימה.

**הרשימה:** בשורה שמעליה כתוב כמה מספרי מדף יש בה, החצים שם מעבירים בין העמודים, ושלושה כפתורים קובעים איך הרשימה נראית: **תמונה וטקסט**, **תמונות** (עם כפתורים להקטנה ולהגדלה) או **טבלה**. ליד כל כתב יד, **קטלוג** ו**ביבליוגרפיה** מציגים את הרשומות הקטלוגיות שלו ואת המחקרים שמזכירים אותו, עם מספרם; העין פותחת אותו בחלון, הספר פותח אותו בעיון, והכוכב מוסיף אותו לרשימה שלכם. לחיצה אחת על כתב יד מסמנת אותו, ופס מעל הרשימה מראה מה אפשר לעשות בו: לפתוח אותו בעיון, לחפש בו, להוסיף אותו לרשימה או לפאזל, או לייצא אותו ל־Excel. מקשי החיצים מעבירים את הסימון לכתב היד הבא או הקודם, Enter פותח את החלון ומקש הרווח בוחר. לחיצה ימנית על כתב יד פותחת תפריט עם כל אלה ועוד: הפאזל, מעבדת הצירופים, הערה, כתיב, והעתקה של הקישור או של מספר המדף. לחיצה על ספרייה או על תחום שליד כתב יד מציגה רק את מה ששייך אליהם. **חיפוש באלה** ו**מקבילות** מחפשים רק בכתבי היד שברשימה; אם מסנן כלשהו לא חל שם, כתוב איזה כשעומדים על הכפתור.

**אחד אחרי השני:** לחיצה כפולה על כתב יד, או לחיצה על העין שלו, פותחת אותו בחלון, הטקסט והתמונה זה לצד זה. הוא נפתח בתמונה שראיתם ברשימה. הפס שבראש החלון הוא הרשימה: מה יש בה, המקום שלכם בה, חצים לכתב היד הבא ולקודם (וגם מקשי החיצים), ותמונות של כתבי היד הסמוכים. הכפתור ^ מסתיר את התמונות ואת הסרגלים של כתב היד, כדי לתת יותר מקום לטקסט ולתמונה, וגם מחזיר אותם. התיבה שם בוחרת את כתב היד המוצג, ומה שנבחר מסומן בירוק. מתחת לפס כתב היד עצמו, עם מספרי העמודים שלו.

**כמה יחד:** סמנו את התיבות של כתבי היד הרצויים, או את התיבה שמעל הרשימה כדי לבחור את הרשימה כולה, על כל עמודיה. הבחירה נשמרת כשעוברים עמוד, כשבוחרים תחום אחר וכשהולכים לעיון וחוזרים. מעל הרשימה מופיע אז פס שכתוב בו כמה נבחרו; לחיצה על המספר מראה את מספר המדף ואת הכותרת של כל אחד, ומאיזו רשימה נבחר, ושם אפשר לבטל בחירה של אחד, של רשימה או של הכול. בפס יש גם מה שאפשר לעשות בהם: **עיון** פותח כתב יד יחיד, ו**שולחן עיון** פותח כמה יחד; **דפדוף בנבחרים** מציג אותם בחלון אחד אחרי השני, **חיפוש בהם** מחפש רק בטקסט של כתבי היד האלה, **לרשימה** ו**פאזל** מעבירים אותם לשם, ו**Excel** נותן קובץ: אתם בוחרים את שמו, ויש בו הפרטים של כל כתב יד, תחילת הטקסט שלו, ואם תרצו גם הביבליוגרפיה.

**מהעיון בחזרה לרשימה:** מעל כתב יד שנפתח מכאן בעיון יש פס שכתוב בו מה יש ברשימה. החצים שלו עוברים לכתב היד הקודם ברשימה ולבא אחריו, לחיצה על המניין פותחת את כתבי היד הסמוכים, ו**חזרה לרשימה** מחזירה לרשימה, במקום של כתב היד שקראתם.

בטלפון, לחיצה אחת על כתב יד פותחת אותו. הכפתור "סינון" פותח את המסננים; שני החיפושים ושלוש התצוגות של הרשימה נמצאים בתפריט ⋮.

כתובת הדף שומרת את הבחירות, ולכן אפשר לשמור אותה או לשתף אותה. ספריות שהוצאתם מהרשימה אינן בכתובת.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    if discovery_available():
        _render_computed_identifications_help('he')
        # Methods section -- see the English half.
        _render_confidence_section('he', precision, band_counts)

    if atlas_preview_available():
        _render_visual_atlas_help('he')

    # === Lists ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-lists"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('star').classes('text-2xl text-primary')
            h2('הרשימות שלי', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
שמרו כתבי יד חשובים ברשימות אישיות להתייחסות עתידית.

**יצירת רשימות:** לחצו על סמל הכוכב ⭐ בכל תוצאת חיפוש, התאמת מקבילות או עמוד עיון כדי להוסיף לרשימה. צרו רשימות חדשות לארגון המחקר לפי נושא, פרויקט או כל קריטריון אחר.

**ניהול רשימות:**
- צפו בכל הרשימות שלכם בעמוד **הרשימות שלי** (הכותרת בעמוד עצמו: **רשימות אישיות**)
- הוסיפו הערות לפריטים בודדים
- ייצאו רשימות לפורמט Excel
- הרשימות מסתנכרנות בין המכשירים שלכם כשאתם מחוברים

**פרויקטים:** קבצו רשימות קשורות ל**פרויקטים** לארגון טוב יותר. לכל פרויקט יכול להיות צבע משלו.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Export ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-export"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('download').classes('text-2xl text-primary')
            h2('ייצוא נתונים', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
בכל שלב, ניתן לייצא תוצאות לשימוש חיצוני:

- **📊 Excel (XLSX) — חוברת מחקרית:** חוברת בת 4 גיליונות מוכנה לציטוט:
  - **תוצאות חיפוש** — התוצאות עם קטעי טקסט, טקסט מלא, סימוני PGP ומהדורה מודפסת, תחומים, וקישור לחיץ לתמונה בכל שורה
  - **כתבי יד** — שורה לכל כתב יד עם קישורים לחיצים ל-PGP, לצפייה בספרייה ול-GenizahSearch
  - **ביבליוגרפיה** — שורה לכל פריט ביבליוגרפי, מקושר לגיליון כתבי היד לפי מזהה מערכת
  - **קרדיט ומידע** — שאילתה, מצב חיפוש, הגדרת מרווח, תאריך, מספר תוצאות
- **📄 Word (DOCX):** דוח מעוצב המתאים לעבודה אקדמית
- **JSON:** פורמט תכנותי. קובץ ה-JSON של תוצאות החיפוש כולל את אותם שדות העשרה כמו חוברת ה-Excel (‎`has_pgp`, `is_printed`, `domains` לכל פריט); ב-JSON של המקבילות אין `has_pgp`/`is_printed`. ה-API הציבורי (ראו **ממשק API ציבורי וכלי AI** למטה) מחזיר `domains` אך לא `has_pgp`/`is_printed`.

כותרות העמודות ושמות הגיליונות מוצגים בעברית או באנגלית, לפי שפת הממשק.

**מיקומי ייצוא:**
- **תוצאות חיפוש:** כפתורי הייצוא מעל טבלת התוצאות
- **תוצאות מקבילות:** כפתורי הייצוא בכותרת התוצאות
- **רשימות:** ייצוא רשימות בודדות מעמוד **הרשימות שלי**
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === ממשק API ציבורי וכלי AI ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props(f'name="help-api"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('api').classes('text-2xl text-primary')
            h2('ממשק API ציבורי וכלי AI', classes='text-xl font-bold', style='color: var(--text-primary);')

        _md('''
מערכת GenizahSearch מציעה ממשק HTTP/JSON ציבורי לחוקרים ולכלי AI הזקוקים לגישה תכנותית לקורפוס.

**נקודות קצה:**
- `POST /api/search` — חיפוש טקסטואלי בקורפוס
- `GET /api/browse` — טעינת תעתיק, מטא-נתונים ותמונה של כתב יד
- `POST /api/parallels` — מציאת כתבי יד מהגניזה הכוללים מקטעים תואמים לטקסט מקור ארוך

**סכמת OpenAPI:** [`/api/openapi.json`](/api/openapi.json) מתעדת את המבנה המלא של ה-API.

**רשומות טקסט פשוט:** רשומת הקטלוג של כל כתב יד היא גם רשומת טקסט פשוט באנגלית, `/manuscript/<system number>` (או `/manuscript?shelfmark=<shelfmark>`), ולכל עמוד מתועתק יש רשומה עם הטקסט שלו. הן אינן דורשות JavaScript ומיועדות לעוזרי AI; בדף העיון מוביל אליהן הקישור "Plain record".

**סקיל Cairo Genizah Research ל-Claude:** [סקיל מוכן לשימוש](https://github.com/gershuni/GenizahSearch/tree/master-main/skills/cairo-genizah-research) המפעיל את ה-API למציאת עדי נוסח לביטוי, פיוט, תשובה, מכתב או חיבור, ומחזיר רשימה מדורגת עם טקסט מתוך עמוד העיון, ייחוס לספרייה וקישורי תמונה.

**עמוד כלי AI:** בעמוד **[כלי AI](/ai)** שבתפריט מפורטות הדרכים הזמינות כעת להשתמש ב-GenizahSearch מתוך עוזר ה-AI שלכם (כגון ChatGPT ו-Claude, או לקוח MCP), עם הוראות חיבור.
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === הספרייה שלי — מסמכים מקומיים ===
    with ui.card().classes('w-full p-6'):
        ui.element('a').props('name="help-my-library"')
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('folder_open').classes('text-2xl text-primary')
            h2('הספרייה שלי — מסמכים מקומיים', classes='text-xl font-bold', style='color: var(--text-primary); direction: rtl; text-align: right;')

        _md('''
[בגרסת התוכנה להורדה](/download) תוכלו להשתמש בסוגי החיפוש השונים גם בתוך קבצים מקומיים (.docx, .pdf, .txt, .html, .xlsx ו-.csv).
        ''', extras=['rtl']).style('color: var(--text-secondary); direction: rtl; text-align: right;')

    # === Contact ===
    with ui.card().classes('w-full p-6'):
        with ui.row().classes('items-center gap-3 mb-4'):
            ui.icon('mail').classes('text-2xl text-primary')
            h2('משוב ויצירת קשר', classes='text-xl font-bold', style='color: var(--text-primary);')

        ui.label('לשאלות, דיווח על באגים או בקשות תכונות:').style('color: var(--text-secondary); direction: rtl; text-align: right;')
        ui.label('gershuni@gmail.com').classes('text-lg font-mono mt-2')
