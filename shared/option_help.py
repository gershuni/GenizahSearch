"""What each search option does: the text of its "?" help, one copy for both apps.

Each entry is one search option: the Search tab's mode and Variants level (`SEARCH_TAB`) and its
Responsa row (`RESPONSA`), or an option of the Composition / Parallels page. It gives the option's name, a lead line that says what it decides
(also the control's one-line tooltip), and then one line per choice under the control's own
label, plus lines that belong to one app only. Both apps build their popup from
it (`desktop/option_help.py`, `web/components/option_help.py`), the web Help renders the same
entries (`web/pages/help.py`), and `Help.html` carries the same lines word for word
(`tests/test_option_help.py` fails when one place is reworded alone).

Every string is an English translation key; `shared/genizah_translations.py` holds the Hebrew.
No figures and no description of the engine: those belong in the spec and the changelog.
"""
from __future__ import annotations

import html
from dataclasses import dataclass

from shared.composition_phrase_switch import phrase_candidates_enabled

BOTH, DESKTOP, WEB = 'both', 'desktop', 'web'

# "?" button's accessible name and tooltip, and the popup's link to Help.
HELP_BUTTON = 'Help: {name}'
LEARN_MORE = 'Learn more'


@dataclass(frozen=True)
class Line:
    text: str
    label: str = ''      # shown before the text: a choice's own label, or a control's name
    value: object = None  # the control value a choice line describes; None for other lines
    app: str = BOTH
    warning: bool = False  # shown in red (the desktop's deep-search line)


@dataclass(frozen=True)
class Entry:
    key: str
    name: str
    lead: str
    lines: tuple
    anchor: str          # the Help section, the same in Help.html (id) and the web Help (help-<anchor>)

    def lines_for(self, app: str, offered=None) -> tuple:
        """This app's lines. With `offered`, the values of the choices the control has, in the
        order it shows them: only those choices, in that order (the other lines stay where
        they are), so a choice the control does not offer here is not described."""
        lines = [ln for ln in self.lines if ln.app in (BOTH, app)]
        if offered is None:
            return tuple(lines)
        rank = {v: i for i, v in enumerate(offered)}
        choices = iter(sorted((ln for ln in lines if ln.value in rank), key=lambda ln: rank[ln.value]))
        return tuple(ln if ln.value is None else next(choices)
                     for ln in lines if ln.value is None or ln.value in rank)

    def values(self) -> tuple:
        return tuple(ln.value for ln in self.lines if ln.value is not None)

    def find(self, app: str, match: str) -> Line:
        """This app's line under the label `match`, or the unlabelled one whose text starts
        with it: a control's tooltip is its own line."""
        for ln in self.lines_for(app):
            if ln.label == match or (not ln.label and ln.text.startswith(match)):
                return ln
        raise KeyError(f'{self.key}: no {app} line {match!r}')


ENTRIES = (
    # The Search tab's mode list. Values are the website's mode values; the desktop list gives
    # each row its value (desktop/catalog_search.py::MODE_VALUES). Catalog is described only
    # where the list offers it.
    Entry(
        'search_tab_mode', 'Search mode',
        'Where the query is looked for, and how closely it must match.',
        (
            # Each text mode's line ends with when to choose it. No line names a place in the
            # list: the list changes (Regex into Advanced, Fuzzy into Variants).
            Line('The words exactly as typed, with no spelling variants. The fastest mode; it does '
                 'not allow for misreadings.', 'Exact (=)', 'exact'),
            Line('Common spelling variants too, such as dalet for resh; a higher level finds '
                 'more, more slowly and with more noise. For a word you expect in another '
                 'spelling. Choose Fuzzy in it to find near spellings instead: when a phrase '
                 'finds nothing, try it first.', 'Variants (?)', 'variants'),
            Line('Formerly Responsa Project. Query syntax in the style of the Bar-Ilan '
                 'Responsa Project: prefixes, suffixes, spellings, wildcards and distances, '
                 'typed or built in a table. For word forms, wildcards and words near each '
                 'other. Choose Regex in it to search with a regular expression instead.',
                 'Advanced (&)', 'responsa'),
            Line('The catalogue titles of the works, not the text of the manuscripts.',
                 'Title ($)', 'Title'),
            Line('The catalogue records about the manuscripts, in Hebrew and English; one result '
                 'per manuscript. For names, places, subjects and dates in the catalogue '
                 'descriptions.', 'Catalog (%)', 'Catalog'),
            Line('Manuscripts by their shelfmark.', 'Shelfmark (#)', 'Shelfmark'),
            Line('Manuscripts by the topic tags of the Princeton Geniza Project.', 'PGP Tags',
                 'pgp_tags'),
            Line('The sign in brackets, typed before the query with a space after it, chooses '
                 'that mode.'),
        ),
        'search-modes',
    ),
    # The choice beside the Search tab's list once Variants is chosen: the three levels (the
    # slider, where Settings turns it on), then Fuzzy, and x1-x3 for the levels. Values are
    # shared/variants.py::variant_preset_of's, and the mode 'fuzzy'.
    Entry(
        'variant_options', 'Variant Level',
        'How widely letters are swapped, and how many letters in each word.',
        (
            Line('Only the most common swaps.', 'Basic', 'basic'),
            Line('More kinds of swap: more results, more slowly.', 'Extended', 'extended'),
            Line('The most kinds of swap: the most results, the slowest, with more noise.',
                 'Maximum', 'maximum'),
            # Fuzzy, a mode of the list until 12.0 (the engine's 'fuzzy'), is Variants' fourth choice.
            Line('Near spellings too, with a letter added, dropped, changed or swapped (two in '
                 'words of five letters or more). A word of one or two letters is searched with '
                 'the spelling variants of the Maximum level instead. A good next try when Exact '
                 'finds nothing: it also finds words the automatic transcription misread.',
                 'Fuzzy', 'fuzzy'),
            Line('Where Settings turns on the slider, it sets the level in finer steps.', app=WEB),
            # The desktop's slider is chosen on Settings' Search tab since 2026-12-08.
            Line('With Slider chosen under Settings › Search › Variants, a slider sets the level in '
                 'finer steps.', app=DESKTOP),
            Line('Settings › Search › Advanced variant settings... shows the pairs each level uses, '
                 'each with its calculated frequency, and takes pairs of your own.', app=DESKTOP),
            # Both apps show x1-x3 in a box with no visible name (the web's "Num Changes"
            # heading is for screen readers only).
            Line('The × box: how many letters in each word may be swapped. Each level keeps its '
                 'own number.'),
        ),
        'search-modes',
    ),
    # The Advanced row opens with a choice of how the query is read, Standard or Regex, each
    # with its "?": Standard's is this one (one line per sign, and the Tabular Search), Regex's
    # is 'regex' below.
    Entry(
        'standard_syntax', 'Standard syntax',
        'Words as typed, and signs that act on a single word.',
        (
            # One line per sign. The English labels are Latin: a Hebrew word with a sign before
            # it shows the sign on the wrong side in English text. For the same reason an English
            # example that starts with a sign opens with a right-to-left mark (U+200F).
            Line('With grammatical prefixes too: ו, ה, ב, כ, ל, מ, ש and their combinations '
                 '(\u200f#שלום: ושלום, השלום, בשלום).', '#word'),
            Line('With grammatical suffixes too: plural endings and possessive suffixes '
                 '(שלום#: שלומו, שלומם, שלומות).', 'word#'),
            Line('In plene and defective spelling too (\u200f%שלום: שלם).', '%word'),
            Line('Any string of letters, even none, at the start of a word, inside it or at its '
                 'end (כ*נים: כנים, כהנים, כוהנים).', '*'),
            Line('Any one of the words in the brackets.', '(a/b)'),
            Line('Rules the word out: results that contain it are not shown.', '-word'),
            Line('The word opens a line (| before it) or ends one (| after it).', '|word / word|'),
            Line('Builds the same kind of query in a table, without typing the signs.',
                 'Tabular Search'),
        ),
        'responsa',
    ),
    # The Advanced row's four switches, after Standard and Regex (hidden with Regex chosen).
    Entry(
        'responsa_options', 'Advanced search',
        'Ways to widen the search for each word.',
        (
            Line('Common spelling variants of each word too.', 'Variants'),
            Line('Each word also with the Arabic article before it, alone or after a preposition '
                 '(ואל, באל, לל and the like).', 'Judeo-Arabic'),
            Line('A word also found when spaces split its letters, as in some automatic '
                 'transcriptions.', 'Flex Spacing'),
            Line('The words in the order typed or in reverse.', 'Bidirectional', app=DESKTOP),
            Line('The words in the order typed or in reverse.', 'Bidirectional Gap', app=WEB),
        ),
        'responsa',
    ),
    # Regex's own "?", beside Standard's: a short tutorial. Each example is checked against the engine
    # (tests/test_regex_tutorial.py). The labels are Latin signs, so no right-to-left mark.
    Entry(
        'regex', 'Regular expressions',
        'A pattern that describes the text sought. It is found anywhere in the text, also inside '
        'a word.',
        (
            Line('Any one character, a space too, but not a line break (ש.ם: שלם, שים).', '.'),
            Line('Any one of the characters in the brackets; א-ת in them is any Hebrew letter '
                 '(ה[מנ]ה: המה, הנה).', '[ ]'),
            Line('Any one character but those in the brackets, a line break too.', '[^ ]'),
            Line('What comes before it, once or not at all (שלו?ם: שלם, שלום).', '?'),
            Line('What comes before it, any number of times, even none (כו*הנים: כהנים, '
                 'כוהנים).', '*'),
            Line('What comes before it, once or more (הו+א: הוא, הווא).', '+'),
            Line('What comes before it, from n to m times ([א-ת]{3,5}: three to five letters in a '
                 'row).', '{n,m}'),
            Line('The pattern before it or the one after it (שלום|שלם).', '|'),
            Line('A group: | and the repeat signs act on all of it ((ו|ה)?שלום: שלום, ושלום, '
                 'השלום); \\1 finds again what the first group found.', '( )'),
            Line('A word edge: \\bאב\\b finds אב as a word of its own, not inside אבא. Niqqud, '
                 'quotation marks, geresh and maqaf are not part of a word.', '\\b'),
            Line('A letter or a digit (\\w); a space or a line break (\\s).', '\\w, \\s'),
            Line('The start and the end of a page\'s text, not of each line; with (?m) at the start '
                 'of the pattern, of each line.', '^, $'),
            Line('\\ before a sign finds the sign itself (\\. finds a full stop).'),
            Line('The text is read as transcribed, niqqud included: a pattern without niqqud does '
                 'not find a pointed word.'),
            Line('A pattern with [ or ] in it reads the text with the square brackets of the '
                 'transcription; any other pattern reads it without them.'),
        ),
        'regex',
    ),
    Entry(
        'search_method', 'Search method',
        'Two ways to look for parallels. Neither replaces the other.',
        (
            Line('Compares runs of letters. Faster, with fewer irrelevant results.',
                 'Letter-level search', 'passage'),
            Line('Compares short runs of words. The older method: slower, but offers Exact / '
                 'Variants / Fuzzy modes and cross-paragraph filtering.',
                 'Chunk search (slower)', 'chunk'),
            Line('Pages with only a line or two of text are found only by chunk search.'),
        ),
        'search-method',
    ),
    Entry(
        'match_width', 'Match width',
        'How far a manuscript may differ from your text and still count as a match.',
        (
            Line('Only copies almost identical to your text.', 'Narrow (near-exact)', 'standard-40'),
            Line('A little more difference allowed.', 'Medium width', 'wide-40'),
            Line('More difference still.', 'Wide width', 'wider-40'),
            Line('Damaged and reworked copies too; the strongest matches still come first.',
                 'Very wide', 'widest-40'),
            Line('The most difference; expect irrelevant results.', 'Maximal (may add noise)', 'max-40'),
        ),
        'letter-level-options',
    ),
    Entry(
        'passage_length', 'Passage length',
        'Whether a short shared passage counts as a match.',
        (
            Line('Substantial overlap only.', 'Normal passages', 'normal'),
            Line('Piyyutim, quotations and badly damaged copies that share only a phrase too; '
                 'more results to go through.', 'Also short passages', 'short'),
            Line('Possible short quotations and damaged parallels too, in a group of their own.',
                 'Also very short passages', 'very_short'),
            Line('Only manuscripts whose match covers at least 120 letters of your text (half of '
                 'it, if your text is shorter).', 'Only long passages', 'long'),
        ),
        'letter-level-options',
    ),
    Entry(
        'search_depth', 'Search depth',
        'How much of the corpus the search examines.',
        (
            Line('Enough for most texts.', 'Normal (fast)', 'normal'),
            Line('More manuscripts, damaged and reworked copies too. Long texts gain the most.',
                 'Deep (slower, more witnesses)', 'deep'),
            Line('The most manuscripts, in the longest time.', 'Deepest (slowest, most)', 'deepest'),
            Line('A deep search cannot be interrupted once it has started.', app=DESKTOP, warning=True),
        ),
        'letter-level-options',
    ),
    Entry(
        'search_mode', 'Search Mode',
        'How closely the manuscripts must match the words of the text.',
        (
            Line('The words as written, as whole words.', 'Exact', 'exact'),
            Line('Common spelling variants too.', 'Variants', 'variants'),
            Line('Near spellings too, with a letter added, dropped, changed or swapped (two in '
                 'words of five letters or more).', 'Fuzzy', 'fuzzy'),
            Line('The slider beside it: how many kinds of letter swap are tried, the most common '
                 'first. Higher finds more spellings, more slowly and with more noise.', app=DESKTOP),
            Line('how many kinds of letter swap are tried.', 'Level', app=WEB),
            Line('how many letters in a word may change.', 'Num Changes', app=WEB),
        ),
        'chunk-options',
    ),
    Entry(
        'chunk_size', 'Chunk size',
        'The text is divided into chunks of this many words.',
        (
            Line('Fewer words: more results, including chance matches.'),
            Line('More words: fewer results, and surer ones.'),
        ),
        'chunk-options',
    ),
    Entry(
        'max_frequency', 'Max frequency',
        'A run of words found on more than this many pages counts as a common phrase, such as '
        'a verse or a formula.',
        (
            Line('The pages where it is found go to the Filtered group.'),
            Line('Raise it if too much ends up there; at 50 or more, nothing is filtered this way.'),
        ),
        'chunk-options',
    ),
    Entry(
        'min_chunks', 'Min. chunk matches',
        'A result is listed only when at least this many different chunks of the text are '
        'found in it.',
        (
            Line('Raise it to drop results that share only one phrase with the text.'),
            Line('When Paragraph search is "Cross-paragraph only" or "Full + Cross-paragraph '
                 'boost", this number is not used; "Min. cross-paragraph matches" in "Advanced '
                 'cross-paragraph settings" takes its place.'),
        ),
        'chunk-options',
    ),
    Entry(
        'paragraph_search', 'Paragraph search',
        'Whether a match may, or must, run across a paragraph break in the text.',
        (
            Line('Useful when the text is made of several paragraphs, each of which may on its '
                 'own be quoted in another work or quote one, while the sequence of paragraphs '
                 'belongs to this work alone. For example: a sequence of blessings (the morning '
                 'blessings, the Amidah), of piyyut stanzas, or of paragraphs in a Talmud '
                 'commentary.'),
            Line('Every chunk of the text, regardless of paragraph breaks.', 'Full search', 'full'),
            Line('Only matches whose text runs across a paragraph break in the text.',
                 'Cross-paragraph only', 'boundary'),
            Line('Everything, with cross-paragraph matches ranked higher.',
                 'Full + Cross-paragraph boost', 'combined'),
            Line('The character that ends a paragraph in the text.', 'Paragraph separator'),
        ),
        'cross-paragraph',
    ),
    Entry(
        'lab_mode', 'Lab Mode (experimental)',
        'An experimental search engine, for copies whose transcription is badly garbled.',
        (
            Line('Each word is matched by its rarest letters, so a word with misread letters can '
                 'still be found; expect more noise.'),
            Line('Results with the words in order and close together come first.'),
            Line('Checks far more candidates for each chunk. Much slower; helps when the text is '
                 'made of common phrases or quotations.', 'Deep Scan'),
            Line('Needs the Lab index: "Rebuild Lab Index", in the Lab Mode panel.', app=DESKTOP),
        ),
        'lab',
    ),
)

BY_KEY = {e.key: e for e in ENTRIES}

# With COMPOSITION_PHRASE_CANDIDATES_ENABLED on (shared/composition_phrase_switch.py) Max
# frequency counts the pages holding the run of words as a phrase, and a page goes to the
# Filtered group only when every run found on it is common: this entry replaces the one above
# while the switch is on. Help.html describes the default, the switch off.
PHRASE_ENTRIES = (
    Entry(
        'max_frequency', 'Max frequency',
        'A run of words found, in this order, on more than this many pages counts as a common '
        'phrase, such as a verse or a formula.',
        (
            Line('The pages where it is found go to the Filtered group, unless a less common run '
                 'of words from the text is found there too.'),
            Line('Raise it if too much ends up there.'),
        ),
        'chunk-options',
    ),
)
_PHRASE_BY_KEY = {e.key: e for e in PHRASE_ENTRIES}

# The order the Help pages list them in, by section.
SEARCH_TAB = ('search_tab_mode', 'variant_options')
RESPONSA = ('standard_syntax', 'responsa_options')
REGEX = ('regex',)

# Regex is the Advanced mode with Regex chosen over Standard. The mode list keeps a choice for it
# (the engine mode 'Regex'), hidden from the list: a saved search, a link, Settings' start mode
# and the old sign / still choose it, and the list then shows it as REGEX_CHOICE.
REGEX_CHOICE = 'Advanced (&) · Regex'
# The Advanced row's other choice, Regex's alternative: the syntax the mode had as Responsa
# Project, named so that its users know it.
STANDARD_CHOICE = 'Standard (Responsa Project style)'
# The mode list's Advanced item, on smaller lines under its name: the two modes it took the place
# of, both still in it (both apps' lists), so that their users find them (advanced_caption).
ADVANCED_ALSO = ('Responsa Project style', 'Regex')
# Fuzzy is the Variants mode with Fuzzy chosen beside the list, after the three levels. The list
# keeps a choice for it (the engine mode 'fuzzy'), hidden from the list, as for Regex; the list
# then shows it as FUZZY_CHOICE, and under Variants a smaller line says Variants includes it.
FUZZY_CHOICE = 'Variants · Fuzzy (~)'
VARIANTS_ALSO = 'Includes Fuzzy (~)'
# A value a control has that its "?" describes under another choice: those hidden choices are
# Advanced's and Variants'.
DESCRIBED_AS = {'Regex': 'responsa', 'fuzzy': 'variants'}
# A left-to-right isolate and its end. Between them a sign or a pattern keeps its order inside a
# right-to-left line (\b, not b\): Qt and the browsers honour them, where Qt ignores <bdi>.
LRI, PDI = '\u2066', '\u2069'
# The regular-expression guide's lines, whose labels are signs shown left to right (shown_label;
# Standard's signs are signs too, but read with their Hebrew).
SIGN_LINES = frozenset(ln for ln in BY_KEY['regex'].lines if ln.label)
# The lines whose label is a sign, in a code box with no colon after it (label_html, the Helps):
# the guide's and Standard's (its Tabular Search line names a button).
BOXED_LINES = SIGN_LINES | frozenset(ln for ln in BY_KEY['standard_syntax'].lines
                                     if ln.label != 'Tabular Search')
METHOD = ('search_method',)
LETTER_LEVEL =('match_width', 'passage_length', 'search_depth')
CHUNK = ('search_mode', 'chunk_size', 'max_frequency', 'min_chunks')


def entry(key: str) -> Entry:
    """The option's entry, as the server or the desktop is set now (PHRASE_ENTRIES)."""
    if key in _PHRASE_BY_KEY and phrase_candidates_enabled():
        return _PHRASE_BY_KEY[key]
    return BY_KEY[key]


def advanced_caption(tr) -> str:
    """The lines under Advanced in both mode lists, one a line (split at \\n): the Responsa
    Project's syntax, then Regex."""
    style, regex = (tr(s) for s in ADVANCED_ALSO)
    return f'{style} /\n{regex}'


def variants_caption(tr) -> str:
    """The line under Variants in both mode lists: it includes Fuzzy."""
    return tr(VARIANTS_ALSO)


def strings() -> set:
    """Every translation key the table uses."""
    out = {HELP_BUTTON, LEARN_MORE, REGEX_CHOICE, STANDARD_CHOICE, *ADVANCED_ALSO, FUZZY_CHOICE,
           VARIANTS_ALSO}
    for e in ENTRIES + PHRASE_ENTRIES:
        out.update((e.name, e.lead))
        for ln in e.lines:
            out.add(ln.text)
            if ln.label:
                out.add(ln.label)
    return out


def ltr(text: str) -> str:
    """*text* kept left to right in a right-to-left line: a sign or a pattern."""
    return f'{LRI}{text}{PDI}'


def shown_label(ln: Line, tr) -> str:
    """A line's label as the popups and both Helps show it: a sign kept left to right."""
    label = tr(ln.label)
    return ltr(label) if ln in SIGN_LINES else label


def label_html(ln: Line, tr, sign_style: str, pad: str = '') -> str:
    """A line's label as both popups show it, before its text: a sign in a code box
    (*sign_style*, *pad* inside its edges; the guide's kept left to right), with no colon after
    it, which would read as part of the sign; any other label in bold, with a colon."""
    label = html.escape(shown_label(ln, tr))
    if ln in BOXED_LINES:
        return f'<code style="{sign_style}">{pad}{label}{pad}</code>'
    return f'<b>{label}:</b>'


def help_markdown(keys, app: str, tr, offered=None) -> str:
    """The entries as a Markdown list, for the web Help: name and lead, then each line
    (`offered`: as in `Entry.lines_for`, for the choices this site offers)."""
    def esc(out):   # a sign is literal text, not emphasis, a link or an escape
        for sign in ('\\', '*', '[', ']'):
            out = out.replace(sign, '\\' + sign)
        return out

    def md(text):
        return esc(tr(text))

    rows = []
    for key in keys:
        e = entry(key)
        rows.append(f'- **{md(e.name)}**: {md(e.lead)}')
        for ln in e.lines_for(app, offered):
            if ln in BOXED_LINES:   # in a code box, read as written (no escapes), with no colon
                rows.append(f'    - `{shown_label(ln, tr)}` {md(ln.text)}')
            else:
                rows.append(f'    - **{esc(shown_label(ln, tr))}:** {md(ln.text)}' if ln.label
                            else f'    - {md(ln.text)}')
    return '\n'.join(rows)
