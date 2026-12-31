# -*- coding: utf-8 -*-
"""The Help Center: ``/help`` lists the topics and finds words in them, ``/help/<topic>`` is a topic's page, and
``/help/all`` has them all on one page.

The texts are ``shared/help/*.md`` (shared/help_source.py), the same source as the desktop's Help. Here are the
pages, what each text waits for on this site (``_on``), and the two parts the site draws itself: the guide to the
computed identifications and the confidence bands, whose wording the honesty gates hold.
"""

import hashlib
import html
from dataclasses import replace
from functools import lru_cache
from pathlib import Path
from typing import Mapping, Optional

from nicegui import ui
from PIL import Image

from shared import help_source, option_help
from shared.discovery_band_labels import (
    BAND_LABELS,
    band_label,
    band_measurement_status,
    NUMERATOR_LABEL,
    DENOMINATOR_LABEL,
    DRAW_SIZE_LABEL,
)
from shared.genizah_translations import TRANSLATIONS
from shared.transcription_credits import served_reading_lines
from web import video_tour
from web.atlas_assets import atlas_preview_available
from web.client_nav import make_link
from web.components.help_address import help_url, topic_url
from web.components.typography import h1, h2, h3
from web.discovery_assets import discovery_available
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.language_address import localized_href
from web.passage_assets import passage_available, passage_multi_witness_available
from web.translations import get_language, tr


def _md(content: str = '', *, extras=None, **kwargs):
    """`ui.markdown`, with a list that follows a line of text still a list.

    Markdown needs a blank line before a list; without one, "**Features:**" and the "- " lines
    under it ran together into one paragraph, in both languages. markdown2's `cuddled-lists` reads them as lists."""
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

def _dictionary_bullets(lang: str) -> str:
    """The dictionaries' bullets, or nothing where no dictionary is served to this reader (an
    editor also reads those switched to editors only, as /browse shows them)."""
    from web.auth_state import GlobalAuthState
    from web.keyboard_shortcuts import expression_dictionaries, served_dictionaries
    editor = GlobalAuthState.is_editor()
    return dictionary_bullets(lang, served_dictionaries(editor), expression_dictionaries(editor))


def _on(name: str) -> bool:
    """Is this one of ``help_source.SWITCHES`` on here now: Help tells only of what this reader has."""
    if name == 'puzzle':
        return WEB_PUZZLE_ENABLED
    if name == 'image_scale':
        from shared.image_scale import image_scale_enabled
        return image_scale_enabled()
    if name == 'reading_differences':
        from shared.reading_differences import reading_differences_enabled
        return reading_differences_enabled() and _word_places_served()
    if name == 'gap_tool':
        from shared.gap_tool import gap_tool_enabled
        return gap_tool_enabled()
    return {
        'atlas': atlas_preview_available, 'catalog': _catalog_served, 'discovery': discovery_available,
        'editions': _editions_served, 'passage': passage_available, 'readings': _readings_served,
        'shelf': _shelf_served, 'witnesses': passage_multi_witness_available, 'word_places': _word_places_served,
    }[name]()


def _offered(key: str) -> Optional[list]:
    """The choices of a search option that this site has now, None for all of them."""
    if key != 'search_tab_mode' or _catalog_served():
        return None
    return [value for value in option_help.entry(key).values() if value != 'Catalog']


def _pages(lang: str, one_page: bool = False) -> list:
    """The topics in *lang*. Links lead to each topic's page, or stay on this one (*one_page*)."""
    return help_source.pages(
        'web', lang, _on, (lambda text: TRANSLATIONS.get(text, text)) if lang == 'he' else str, offered=_offered,
        slots={'dictionaries': _dictionary_bullets(lang), 'readings_credit': _reading_note(lang)},
        link=(lambda name: f'#help-{name}') if one_page else (lambda name: localized_href(help_url(name))),
        picture=_picture)


#: Where the site gives the pictures of Help (web/main.py).
PICTURES_PATH = '/static/help'


@lru_cache(maxsize=64)
def _picture(file: Path, shows: str) -> str:
    """A picture of the screen, which opens by itself, larger, when it is pressed."""
    with Image.open(file) as image:
        width, height = image.size
    address = f'{PICTURES_PATH}/{file.name}?v={hashlib.sha256(file.read_bytes()).hexdigest()[:10]}'
    tall = ' class="help-tall"' if height > width else ''
    return (f'<a href="{address}" target="_blank"><img src="{address}" alt="{html.escape(shows)}" width="{width}" '
            f'height="{height}" loading="lazy"{tall}></a>')


def _reading_note(lang: str) -> str:
    """MiDRASH-Dicta's credit under MiDRASH's citation, while it is served."""
    return '\n'.join(f'**{line.partition(":")[0]}:**{line.partition(":")[2]}\n' for line in served_reading_lines(lang))


# ---------------------------------------------------------------------------
# The pages
# ---------------------------------------------------------------------------

STYLES = '''
.help-page { width: 100%; max-width: 72rem; margin: 0 auto; padding: 1rem; color: var(--text-secondary); line-height: 1.7; }
.help-page [id^="help-"], .help-page a[name] { scroll-margin-top: 80px; }
.help-lead { font-size: 1.05rem; color: var(--text-secondary); }
.help-topics { display: grid; grid-template-columns: repeat(auto-fill, minmax(min(100%, 19rem), 1fr)); gap: 1rem; width: 100%; }
.help-topic { display: flex; flex-direction: column; gap: .4rem; padding: 1.1rem 1.25rem; border-radius: 12px;
    border: 1px solid var(--border-light); background: var(--bg-secondary); }
.help-topic-name { display: flex; align-items: center; gap: .6rem; color: var(--primary-700); font-weight: 700;
    font-size: 1.1rem; text-decoration: none; min-height: 44px; }
.help-topic-name .q-icon { font-size: 1.5rem; }
.help-links { display: flex; flex-wrap: wrap; gap: .1rem .9rem; font-size: .92rem; }
.help-links a, .help-aside a, .help-ways a { color: var(--primary-700); text-decoration: none; }
.help-links a:hover, .help-aside a:hover, .help-ways a:hover, .help-topic-name:hover { text-decoration: underline; }
.help-grid { display: grid; grid-template-columns: minmax(0, 1fr); gap: 1.5rem; width: 100%; align-items: start; }
.help-aside { display: flex; flex-direction: column; gap: .35rem; padding: .9rem 1.1rem; border-radius: 12px;
    background: var(--bg-tertiary); font-size: .95rem; }
.help-aside-title { font-weight: 700; color: var(--text-primary); }
.help-part { padding: 0 0 1.75rem; border-bottom: 1px solid var(--border-light); margin-bottom: 1.75rem; }
.help-part:last-child { border-bottom: 0; margin-bottom: 0; }
.help-md table { border-collapse: collapse; margin: .75rem 0; max-width: 100%; }
.help-md th, .help-md td { border: 1px solid var(--border-light); padding: .4rem .7rem; text-align: start; vertical-align: top; }
.help-md th { background: var(--bg-tertiary); color: var(--text-primary); }
.help-md li { margin-bottom: .35rem; }
.help-md td code { white-space: nowrap; }
.help-md img { display: block; width: auto; height: auto; max-width: min(100%, 46rem); margin: 1rem 0; border-radius: 10px;
    border: 1px solid var(--border-light); }
.help-md img.help-tall { max-width: min(100%, 24rem); }
.help-md h3, .help-md h4 { font-size: 1.05rem; font-weight: 700; line-height: 1.5; margin: 1.1rem 0 .35rem;
    color: var(--text-primary); }
.help-found { display: flex; flex-direction: column; gap: .15rem; padding: .7rem 0; border-bottom: 1px solid var(--border-light); }
.help-found a { font-weight: 600; color: var(--primary-700); text-decoration: none; }
.help-ways { display: flex; flex-wrap: wrap; gap: .25rem 1.5rem; }
.help-ways a { display: inline-flex; align-items: center; gap: .4rem; min-height: 44px; font-weight: 600; }
.help-next { display: flex; justify-content: space-between; gap: 1rem; flex-wrap: wrap; width: 100%; }
@media (min-width: 1100px) {
    .help-grid { grid-template-columns: minmax(0, 1fr) 15rem; }
    .help-aside { position: sticky; top: 80px; order: 2; }
}
@media (max-width: 640px) { .help-md table { display: block; overflow-x: auto; } }
'''

#: The section an address names is drawn after the page has loaded, so the browser did not go to it.
_GO_TO_SECTION = '''
(() => {
    const name = decodeURIComponent(location.hash.slice(1));
    if (!name.startsWith('help-')) return;
    let tries = 40;
    const go = () => {
        const at = document.getElementById(name) || document.getElementsByName(name)[0];
        if (at) at.scrollIntoView(); else if (tries--) setTimeout(go, 100);
    };
    go();
})();
'''


def _link(text: str, href: str, icon: str = '', classes: str = '', mark: str = ''):
    link = make_link(ui.element('a').classes(classes), localized_href(href))
    if mark:
        link.props(f'data-testid={mark}')
    with link:
        if icon:
            ui.icon(icon).props('aria-hidden=true')
        ui.label(text)
    return link


def _draw_part(part: help_source.Part, lang: str, heading, below, precision, band_counts) -> None:
    if part.draw == 'computed':
        _render_computed_identifications_help(lang)
        return
    if part.draw == 'confidence':
        _render_confidence_section(lang, precision, band_counts)
        return
    with ui.element('section').classes('help-part w-full').props(f'id=help-{part.anchor}').mark(f'help-{part.anchor}'):
        for name in part.also:
            ui.element('a').props(f'name="help-{name}"')
        heading(part.title, classes='text-xl font-bold mb-2', style='color: var(--text-primary);')
        # Not sanitized: it is the site's own text, and a picture's link would lose its target (a window of its own).
        _md(part.text if below is h3 else part.text.replace('\n### ', '\n#### '), sanitize=False).classes('w-full')


def _with_words(shown: list, lang: str) -> list:
    """*shown* for finding in it: a section the site draws itself has no text of its own (``Part.draw``), and gets the
    words of its drawing, which is made and taken away. Its first is its heading, the section's title."""
    def words(part: help_source.Part) -> help_source.Part:
        if not part.draw:
            return part
        with ui.element('div') as drawing:
            _draw_part(part, lang, h2, h3, None, None)
        said = [getattr(one, 'text', '') or getattr(one, 'content', '') for one in drawing.descendants()]
        drawing.delete()
        return replace(part, text='\n\n'.join([one for one in said if one][1:]))
    return [replace(page, parts=tuple(map(words, page.parts))) for page in shown]


def _start(lang: str):
    ui.add_css(STYLES)
    ui.run_javascript(_GO_TO_SECTION)
    direction = 'rtl' if lang == 'he' else 'ltr'
    return ui.element('div').classes('help-page flex flex-col gap-5 fade-in').props(f'dir={direction} lang={lang}')


def _title(text: str) -> None:
    h1(text, classes='text-3xl font-bold', style='color: var(--text-primary);')


def create_help_page() -> None:
    """``/help``: the topics, and a box that finds words in all of them."""
    lang = get_language()
    shown = _pages(lang)
    with _start(lang):
        _title(tr('Help Center'))
        box = ui.input(placeholder=tr('Find in Help')).props(
            f'outlined clearable type=search aria-label="{tr("Find in Help")}"').classes('w-full').style(
            'max-width: 36rem;').mark('help-find')
        with box.add_slot('prepend'):
            ui.icon('search').props('aria-hidden=true')
        found = ui.element('div').classes('w-full').props('aria-live=polite').mark('help-found')
        topics = ui.element('div').classes('help-topics')
        with topics:
            for page in shown:
                with ui.element('div').classes('help-topic').mark(f'help-topic-{page.slug}'):
                    _link(page.title, topic_url(page.slug), page.icon, 'help-topic-name')
                    ui.label(page.lead)
                    if len(page.parts) > 1:
                        with ui.element('div').classes('help-links'):
                            for part in page.parts:
                                _link(part.title, help_url(part.anchor))
        with ui.element('div').classes('help-ways'):
            _link(video_tour.words('watch_tour', lang), video_tour.TOUR_PATH, 'smart_display', mark='help-video-tour')
            _link(tr("What's New in every version"), '/whats-new', 'new_releases', mark='help-whats-new')
            _link(tr('All of Help on one page'), topic_url('all'), 'article', mark='help-all')
        with ui.row().classes('items-center gap-2'):
            ui.label(tr('Questions, problems and ideas:'))
            ui.link('gershuni@gmail.com', 'mailto:gershuni@gmail.com')

    findable: list = []

    def look(_event=None) -> None:
        words = (box.value or '').strip()
        found.clear()
        topics.set_visibility(not words)
        if not words:
            return
        with found:
            findable[:] = findable or _with_words(shown, lang)
            hits = help_source.find(findable, words)
            if not hits:
                ui.label(tr('Nothing in Help has these words.'))
            for page, part, around in hits:
                with ui.element('div').classes('help-found'):
                    _link(f'{page.title} › {part.title}' if part.title != page.title else part.title,
                          help_url(part.anchor))
                    ui.label(around)

    box.on_value_change(look)


def create_help_topic(slug: str, precision=None, band_counts=None) -> bool:
    """A topic's page; False when this site has no such topic now."""
    lang = get_language()
    shown = _pages(lang)
    at = next((n for n, page in enumerate(shown) if page.slug == slug), None)
    if at is None:
        return False
    page = shown[at]
    with _start(lang):
        with ui.element('nav').classes('help-ways').props(f'aria-label="{tr("Help Center")}"'):
            _link(tr('Help Center'), '/help', 'arrow_forward' if lang == 'he' else 'arrow_back', mark='help-home')
        _title(page.title)
        ui.label(page.lead).classes('help-lead')
        with ui.element('div').classes('help-grid'):
            if len(page.parts) > 1:
                with ui.element('nav').classes('help-aside').props(f'aria-label="{tr("Contents")}"'):
                    ui.label(tr('Contents')).classes('help-aside-title')
                    for part in page.parts:
                        ui.link(part.title, f'#help-{part.anchor}')
            with ui.element('div').classes('w-full'):
                for part in page.parts:
                    _draw_part(part, lang, h2, h3, precision, band_counts)
        with ui.element('nav').classes('help-ways help-next').props(f'aria-label="{tr("Other topics")}"'):
            for other, icon in ((shown[at - 1] if at else None, 'arrow_forward' if lang == 'he' else 'arrow_back'),
                                (shown[at + 1] if at + 1 < len(shown) else None,
                                 'arrow_back' if lang == 'he' else 'arrow_forward')):
                if other is None:
                    ui.element('span')
                else:
                    _link(other.title, topic_url(other.slug), icon)
    return True


def create_help_all(precision=None, band_counts=None) -> None:
    """``/help/all``: every topic on one page, to read through, to print, or to search in the browser."""
    lang = get_language()
    shown = _pages(lang, one_page=True)
    with _start(lang):
        with ui.element('nav').classes('help-ways'):
            _link(tr('Help Center'), '/help', 'arrow_forward' if lang == 'he' else 'arrow_back', mark='help-home')
        _title(tr('All of Help on one page'))
        with ui.element('nav').classes('help-aside').props(f'aria-label="{tr("Contents")}"').style('position: static;'):
            for page in shown:
                ui.link(page.title, f'#help-{page.slug}')
        for page in shown:
            with ui.element('div').classes('w-full'):
                ui.element('a').props(f'name="help-{page.slug}"')
                h2(page.title, classes='text-2xl font-bold mb-3', style='color: var(--primary-700);')
                for part in page.parts:
                    _draw_part(part, lang, h3, None, precision, band_counts)
