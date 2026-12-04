"""What each search option does: the text of its "?" help, one copy for both apps.

Each entry is one search option: the Search tab's mode (`SEARCH_TAB`) or an option of the
Composition / Parallels page. It gives the option's name, a lead line that says what it decides
(also the control's one-line tooltip), and then one line per choice under the control's own
label, plus lines that belong to one app only. Both apps build their popup from
it (`desktop/option_help.py`, `web/components/option_help.py`), the web Help renders the same
entries (`web/pages/help.py`), and `Help.html` carries the same lines word for word
(`tests/test_option_help.py` fails when one place is reworded alone).

Every string is an English translation key; `shared/genizah_translations.py` holds the Hebrew.
No figures and no description of the engine: those belong in the spec and the changelog.
"""
from __future__ import annotations

from dataclasses import dataclass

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


ENTRIES = (
    # The Search tab's mode list. Values are the website's mode values; the desktop list gives
    # each row its value (desktop/catalog_search.py::MODE_VALUES). Catalog is described only
    # where the list offers it.
    Entry(
        'search_tab_mode', 'Search mode',
        'Where the query is looked for, and how closely it must match.',
        (
            Line('The words exactly as typed, with no spelling variants.', 'Exact (=)', 'exact'),
            Line('Common spelling variants too, such as dalet for resh; a higher level finds more, '
                 'more slowly and with more noise.', 'Variants (?)', 'variants'),
            Line('Query syntax in the style of the Bar-Ilan Responsa Project: prefixes, suffixes, '
                 'spellings, wildcards and distances, typed or built in a table.',
                 'Responsa (R)', 'responsa'),
            Line('Near spellings too, with a letter added, dropped, changed or swapped (two in '
                 'words of five letters or more).', 'Fuzzy (~)', 'fuzzy'),
            Line('Patterns in regular-expression syntax, for experienced users.', 'Regex (/)', 'Regex'),
            Line('The catalogue titles of the works, not the text of the manuscripts.',
                 'Title ($)', 'Title'),
            Line('The catalogue records about the manuscripts, in Hebrew and English; one result '
                 'per manuscript.', 'Catalog (%)', 'Catalog'),
            Line('Manuscripts by their shelfmark.', 'Shelfmark (#)', 'Shelfmark'),
            Line('Manuscripts by the topic tags of the Princeton Geniza Project.', 'PGP Tags',
                 'pgp_tags'),
            Line('The sign in brackets, typed before the query with a space after it, chooses '
                 'that mode.'),
        ),
        'search-modes',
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
                 'Very wide (default)', 'widest-40'),
            Line('The most difference; expect irrelevant results.', 'Maximal (may add noise)', 'max-40'),
        ),
        'letter-level-options',
    ),
    Entry(
        'passage_length', 'Passage length',
        'Whether a short shared passage counts as a match.',
        (
            Line('Substantial overlap only.', 'Normal passages (default)', 'normal'),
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
            Line('Enough for most texts.', 'Normal (fast, default)', 'normal'),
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

# The order the Help pages list them in, by section.
SEARCH_TAB = ('search_tab_mode',)
METHOD = ('search_method',)
LETTER_LEVEL =('match_width', 'passage_length', 'search_depth')
CHUNK = ('search_mode', 'chunk_size', 'max_frequency', 'min_chunks')


def entry(key: str) -> Entry:
    return BY_KEY[key]


def strings() -> set:
    """Every translation key the table uses."""
    out = {HELP_BUTTON, LEARN_MORE}
    for e in ENTRIES:
        out.update((e.name, e.lead))
        for ln in e.lines:
            out.add(ln.text)
            if ln.label:
                out.add(ln.label)
    return out


def help_markdown(keys, app: str, tr, offered=None) -> str:
    """The entries as a Markdown list, for the web Help: name and lead, then each line
    (`offered`: as in `Entry.lines_for`, for the choices this site offers)."""
    rows = []
    for key in keys:
        e = BY_KEY[key]
        rows.append(f'- **{tr(e.name)}**: {tr(e.lead)}')
        for ln in e.lines_for(app, offered):
            rows.append(f'    - **{tr(ln.label)}:** {tr(ln.text)}' if ln.label else f'    - {tr(ln.text)}')
    return '\n'.join(rows)
