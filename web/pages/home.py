# -*- coding: utf-8 -*-
"""
The home page - Dicta Genizah Search

- one search box that takes text, a shelfmark or a system number; beside its button, the two
  other ways to a manuscript (the shelf, the catalogue records); under it, the corpus in numbers
- two boxes for a visitor with no query: what the site has, what the Genizah is
- the research tools: a card each for the main six, and a row for the side menu's others
- the reference sections: data sources and citation, about, questions
"""

import asyncio
import html
import logging

from nicegui import run, ui
from shared.transcription_credits import served_reading_lines
from web.state import state
from web.supabase_client import get_user_client
from web.auth_state import GlobalAuthState
from web.client_guard import client_gone, show_load_error
from web.client_nav import go_to_js
from web.translations import tr, is_rtl, get_language
from web.components.typography import h1, h2, h3
from web.tool_icons import tool_icon
from web.components.tool_card import TOOL_CARD_STYLES, tool_card
from web.discovery_assets import discovery_available
from web.atlas_assets import atlas_preview_available
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.analytics import posthog_capture
from web.home_query import catalogue_has_shelfmark, catalogue_search_target, home_query_target
from web.catalog_assets import catalog_available
from web import hebrew_keyboard, video_tour
from web.components.shelf_pick import browse_url_for_pick, shelf_pick_button
from web.components import midrash_link, whats_new_sign
from web.components.mode_list import CATALOG_MODE_TIP
from web.reading_desk_handoff import choice_limit as desk_choice_limit, open_in_reading_desk
from web.manuscript_indexing import BODLEIAN_URL, FGP_URL, NLI_URL, PGP_URL

logger = logging.getLogger(__name__)

#: The home page's "Data Sources" box, after MiDRASH's citation: each source as
#: ((name, link), ...), what the site has from it, in short. English; Hebrew in
#: shared/genizah_translations.py. README.md's "Credits & Data" gives each in more detail. The
#: dictionaries are left out: each dictionary panel credits its own.
#:
#: Each phrase is what the code shows from the source:
#: - NLI: the catalogue is libraries.csv (its rows added from FGP's catalogue came through NLI too);
#:   the Ktiv bibliography is MARC 581 (web/components/bibliography_dialog.py); the cross-reference
#:   is nli_crossref.db's nli_images (web/page_count.py, web/pages/browse.py). Its images are the
#:   default where no library server's are shown (web/components/image_resolution.py). All of
#:   FGP's data came from NLI in the FIST database (docs/architecture/DATA_LIFECYCLE.md).
#: - FGP: fist_data/fjms_enrichment.db (domains, catalogue, references, bibliography, measurements,
#:   joins), visual_similarity.db (suggested joins), the shelfmark tree's order, and
#:   fgp_data/fgp_transcriptions.db (transcriptions; Hebrew and English translations).
#: - PGP: pgp_data/pgp.db (editions and translations, document type, languages, dates,
#:   descriptions, tags; its joins). Its Hebrew descriptions and tag names are the site's.
#: - Bodleian: oxford_full_db.json and the images of hebrew.bodleian.ox.ac.uk.
#: - Cambridge: CUDL's classmarks in the shelfmark search (shared/shelfmark_bridge.py), its TEI
#:   record linked from the record page (shared/library_manifests.py), its item list behind
#:   catalogue rows missing from NLI's (scripts/generate_synthetic_rows.py); images of CUL and
#:   Mosseri records whose CUDL pages line up (shared/cudl_identity.py).
#: - Manchester: its LUNA server; Penn: the Katz Center's manuscripts, from its digital
#:   collections; JTS: Princeton's digital library.
DATA_SOURCES = (
    ((('National Library of Israel (Ktiv)', NLI_URL),),
     "The catalogue, the Ktiv bibliography, the cross-reference of manuscript images, and images "
     "wherever the holding library's own are not shown. The Friedberg Genizah Project's data came "
     "to this site through it."),
    ((('Friedberg Genizah Project (FGP)', FGP_URL),),
     "Catalogue records and descriptions, domains, bibliography, measurements, the shelf order, "
     "joins and suggested joins, and scholarly transcriptions and translations."),
    ((('Princeton Geniza Project (PGP)', PGP_URL),),
     "Scholarly editions and translations, document descriptions, dates and tags, and the "
     "grouping of fragments into documents."),
    ((('Bodleian Libraries', BODLEIAN_URL),),
     "The catalogue and images of the Oxford fragments."),
    ((('Cambridge Digital Library', 'https://cudl.lib.cam.ac.uk/'),),
     "Some catalogue data, and images of manuscripts of Cambridge University Library and the "
     "Mosseri Collection."),
    ((('University of Manchester Library', 'https://www.library.manchester.ac.uk/'),
      ('University of Pennsylvania Libraries', 'https://digitalcollections.library.upenn.edu/'),
      ('Jewish Theological Seminary Library', 'https://www.jtsa.edu/library-special-collections/')),
     "Images of manuscripts they hold; the Seminary's through Princeton's digital library."),
)
#: Sefaria: the Parallels Search loads its texts (web/pages/parallels.py). Computed
#: Identifications match fragments mostly against its texts, with other open sources
#: (shared/discovery_visibility.py), so they are named only while they are served.
SEFARIA = (('Sefaria', 'https://www.sefaria.org/'),)
SEFARIA_DETAIL = "Classical Jewish texts for the Parallels Search."
SEFARIA_DETAIL_WITH_IDENTIFICATIONS = "Classical Jewish texts for the Parallels Search and Computed Identifications."
#: Every machine translation of catalogue data (web/pages/help.py, "Catalog & Metadata Translations").
DICTA_TRANSLATION = (
    (('Dicta Translation', 'https://translate.dicta.org.il/'),),
    "Machine translation of the catalogue data between Hebrew and English.")


def data_sources(identifications_shown: bool) -> tuple:
    """The "Data Sources" box's lines after MiDRASH's citation; the Sefaria line names Computed
    Identifications only when they are served."""
    sefaria_detail = SEFARIA_DETAIL_WITH_IDENTIFICATIONS if identifications_shown else SEFARIA_DETAIL
    return DATA_SOURCES + ((SEFARIA, sefaria_detail), DICTA_TRANSLATION)


def _data_source_html(names, detail: str) -> str:
    """One line of the "Data Sources" box: the source's linked name(s), then what the site has from it."""
    link_style = 'color: var(--primary-600); text-decoration: none; font-weight: 600;'
    links = ', '.join(
        f'<a href="{html.escape(url)}" target="_blank" rel="noopener noreferrer" style="{link_style}">'
        f'{html.escape(tr(name))}</a>'
        for name, url in names)
    return f'{links} — {html.escape(tr(detail))}'


def _open_picked_in_browse(selection: dict) -> None:
    """A manuscript picked from the shelf on the home page opens in Browse at its place."""
    ui.navigate.to(browse_url_for_pick(selection))

#: The page's own layout. Every colour is a theme variable of common.css, so the three themes need
#: nothing here.
HOME_STYLES = """
/* The hero: one axis, everything centred. Over the box: the title, what the site holds, and the
   caveat about it. Beside the box's button: the other ways to a manuscript. Nothing under the
   box: the block ends with this site's own search. */
.gs-home-hero {
    display: flex; flex-direction: column; align-items: center; gap: 12px; padding: 36px 32px 28px;
    text-align: center;
    /* The Start page's ground (web/pages/start.py, .start-hero), so the two pages open alike: a
       soft light from the corner over the theme's two surfaces, its rounding and its shadow.
       Theme variables only: it follows the three themes, and the page still loads no image. */
    border: 1px solid var(--border-light); border-radius: 22px;
    background:
        radial-gradient(circle at 88% 0%, color-mix(in srgb, var(--primary-600) 18%, transparent), transparent 34%),
        linear-gradient(135deg, var(--bg-card), var(--bg-secondary));
    box-shadow: var(--shadow-md);
    /* The corpus numbers (.gs-home-stats) lay out by the hero's width, which the side menu
       takes from, not by the window's. */
    container: home-hero / inline-size;
}
.gs-home-title { font-size: 1.75rem; line-height: 1.25; font-weight: 700; margin: 0; color: var(--text-primary); text-wrap: balance; }
/* common.css puts every Hebrew heading at the right with !important (.hebrew-mode h1); two
   classes outrank it, so the title is on the hero's axis in Hebrew as in English. */
.gs-home-hero .gs-home-title { text-align: center !important; }
.gs-home-lead { font-size: 1rem; line-height: 1.6; color: var(--text-secondary); max-width: 54rem; text-wrap: balance; }
.gs-home-search { width: 100%; max-width: 58rem; justify-content: center; flex-wrap: wrap; row-gap: 4px; margin-top: 6px; }
/* The box keeps room for its placeholder (21rem); what does not fit beside it goes under it. */
.gs-home-search .hero-search-input { flex: 1 1 21rem; max-width: 40rem; }
.gs-home-search-btn { min-height: 56px; padding-inline: 28px; font-size: 1.05rem; font-weight: 700; }
.gs-home-search .q-btn--flat { flex: none; }
/* The other ways to a manuscript: quiet, so the button stays the one filled thing in the row.
   Beside the button they are one under the other (11rem holds one, not two); in a row too short
   for that (under 47rem) the limit turns large and positive, so they go under the box as one
   line. */
.gs-home-otherways {
    display: flex; flex-flow: row wrap; flex: none; column-gap: 10px;
    max-width: max(11rem, (47rem - 100%) * 999);
}
.gs-home-otherways:empty { display: none; }
.gs-home-otherways .q-btn { min-height: 26px; padding: 0 6px; font-size: .88rem; }
.gs-home-caveat { margin-top: 2px; font-size: .78rem; line-height: 1.5; color: var(--text-muted); }
.gs-home-caveat a { color: var(--primary-600); text-decoration: none; }
.gs-home-caveat a:hover, .gs-home-caveat a:focus-visible { text-decoration: underline; }
/* The two boxes for a visitor with no query. Each is a question and two answers, the main one
   first and bold: a link, not a filled button, so the Search button stays the page's one filled
   action. The tint is the theme's own primary over its card colour, so it follows the three
   themes. */
.gs-home-doors { display: grid; gap: 16px; grid-template-columns: repeat(auto-fit, minmax(min(100%, 300px), 1fr)); }
.gs-home-door {
    display: grid; grid-template-columns: auto 1fr; column-gap: 12px; row-gap: 2px;
    align-content: start; padding: 16px 18px; border-radius: 12px;
    background: color-mix(in srgb, var(--primary-600) 7%, var(--bg-card));
    border: 1px solid color-mix(in srgb, var(--primary-600) 28%, var(--border-light));
}
.gs-home-door-icon {
    grid-row: 1 / span 2; align-self: start; width: 40px; height: 40px; border-radius: 50%;
    display: flex; align-items: center; justify-content: center; font-size: 1.35rem;
    background: var(--primary-700); color: var(--text-inverse);
}
.gs-home-door-title { grid-column: 2; font-size: 1.05rem; line-height: 1.35; font-weight: 700; margin: 0; color: var(--text-primary); }
.gs-home-door-items { grid-column: 2; align-items: flex-start; margin-top: 2px; }
a.gs-home-door-link {
    display: inline-flex; align-items: center; gap: 5px; min-height: 28px;
    color: var(--primary-700); font-size: .9rem; font-weight: 500; text-decoration: none;
}
a.gs-home-door-link.gs-home-door-go { font-weight: 700; }
a.gs-home-door-link .q-icon { font-size: 1rem; }
a.gs-home-door-link:hover, a.gs-home-door-link:focus-visible { text-decoration: underline; }
.gs-home-h2 { font-size: 1.25rem; line-height: 1.3; font-weight: 700; margin: 0; color: var(--text-primary); }
/* Six cards, three and three, else two, two and two, else one under another; then More tools, a
   row of its own. A column is never narrower than a third of the row (so never four in a row) nor
   than 240px (so two under 752px = 3 x 240 + 2 gaps); the 1px keeps three from missing by a
   rounding. The row is More tools' size container. */
.gs-home-tools {
    display: grid; gap: 16px; container: home-tools / inline-size;
    grid-template-columns: repeat(auto-fit, minmax(min(100%, max(240px, (100% - 33px) / 3)), 1fr));
}
a.gs-home-elsewhere-go { text-decoration: none; }
/* The card itself is web/components/tool_card.py's (TOOL_CARD_STYLES), the About page's too.
   Text Search and AI tools hold links of their own (the search's modes, the assistants'
   listings), so neither can be one link as the other cards are: its name is the link, stretched
   over the card (a.gs-home-tool-main), and its links sit above. */
/* The search's modes: three short words, a dot between each. A word's dot sits in the gap before
   it, and the row clips its two sides: when the words wrap, the dot before a line's first word is
   cut away, so no line ends or starts with a dot. */
.gs-home-tool-links.gs-home-search-modes { column-gap: 14px; clip-path: inset(-6px 0); }
.gs-home-search-modes > a.gs-home-tool-link { position: relative; }
.gs-home-search-modes > a.gs-home-tool-link + a.gs-home-tool-link::before {
    content: '\\00b7'; content: '\\00b7' / ''; position: absolute; inset-inline-start: -14px; width: 14px;
    text-align: center; color: var(--text-secondary); font-weight: 400;
}
/* While a listing's launch is announced (web/ai_listings.py). */
.gs-home-tool.gs-ai-new { border-color: var(--primary-700); border-width: 2px; }
/* More tools: the side menu's other tools, a row across the cards: its name, then after a hairline
   a link to each with the menu's icon, as many to a line as fit (a name never breaks). In a narrow
   row the links go under the name. */
.gs-home-tool.gs-home-more-card {
    grid-column: 1 / -1; flex-direction: row; align-items: center; column-gap: 14px; padding-block: 12px;
}
.gs-home-more-card > .gs-home-tool-icon { top: 50%; transform: translateY(-50%); }
/* The name's wrapper (web/components/typography.py) is a full-width block: in the row it takes
   its name's width, and the links the rest. */
.gs-home-more-card > div { flex: none; width: auto; }
.gs-home-more {
    flex: 1 1 0; min-width: 0;
    display: flex; flex-wrap: wrap; column-gap: 16px; row-gap: 0; margin: 0; list-style: none;
    padding: 0; padding-inline-start: 14px; border-inline-start: 1px solid var(--border-light);
}
@container home-tools (max-width: 40rem) {
    .gs-home-tool.gs-home-more-card { flex-direction: column; align-items: stretch; padding-block: 16px; }
    .gs-home-more { flex: none; }
    .gs-home-more-card > .gs-home-tool-icon { top: 15px; transform: none; }
    .gs-home-more { padding-inline-start: 0; border-inline-start: 0; }
}
a.gs-home-more-link {
    display: inline-flex; align-items: center; gap: 6px; min-height: 28px; white-space: nowrap;
    color: var(--primary-700); font-size: .88rem; font-weight: 600; text-decoration: none;
}
a.gs-home-more-link .q-icon { font-size: 18px; opacity: .85; }
a.gs-home-more-link:hover, a.gs-home-more-link:focus-visible { text-decoration: underline; }
/* The cards are the page's whole list of tools: the main six, and More tools for the menu's
   others. Those were once a line of bare names under the cards ("More:"), which read as the menu
   twice and went; a card with each tool's icon offers them where a visitor chooses a tool. */
/* MiDRASH's own search, on MiDRASH's site (web/components/midrash_link.py::home_line): one quiet
   line under the cards, lighter than this site's own tools. */
.gs-home-elsewhere {
    display: flex; flex-wrap: wrap; align-items: center; column-gap: 18px; row-gap: 0;
    padding-inline: 4px; font-size: .9rem;
}
.gs-home-elsewhere-label { color: var(--text-muted); }
.gs-home-elsewhere-link { display: inline-flex; align-items: center; min-width: 0; }
a.gs-home-elsewhere-go {
    display: inline-flex; align-items: center; gap: 6px; min-height: 28px; min-width: 0;
    color: var(--primary-700); font-weight: 500;
}
a.gs-home-elsewhere-go:hover, a.gs-home-elsewhere-go:focus-visible { text-decoration: underline; }
/* The corpus in numbers, the hero's last line: five figures under the box they are searched
   with, divided by hairlines. The figures grow with the hero up to 1.55rem, so the five keep one
   line while a column holds the widest (1,019,886: 4.6em) -- down to a 30rem hero; in a narrower
   one, a phone's, two to a line and the fifth across, no hairlines. */
.gs-home-stats {
    display: grid; grid-template-columns: repeat(5, minmax(0, 1fr)); width: 100%; max-width: 58rem;
    margin-top: 10px; padding-top: 14px; border-top: 1px solid var(--border-light);
}
.gs-home-stat { display: flex; flex-direction: column; align-items: center; padding: 2px 4px; text-align: center; }
.gs-home-stat + .gs-home-stat { border-inline-start: 1px solid var(--border-light); }
.gs-home-stat b {
    font-size: clamp(1.1rem, 3.5cqi, 1.55rem); line-height: 1.2; font-weight: 800; color: var(--primary-700);
    font-variant-numeric: tabular-nums;
}
.gs-home-stat span { font-size: .8rem; line-height: 1.4; color: var(--text-muted); }
@container home-hero (max-width: 30rem) {
    .gs-home-stats { grid-template-columns: 1fr 1fr; row-gap: 10px; }
    .gs-home-stat + .gs-home-stat { border-inline-start: 0; }
    .gs-home-stat:last-child { grid-column: 1 / -1; }
    .gs-home-stat b { font-size: 1.35rem; }
}
/* The reference sections (sources, about, questions): one look for the three. Their text is
   interface text: its dir attribute would otherwise take the reading font of common.css. */
.gs-home-ref {
    padding: 18px 22px; background: var(--bg-tertiary);
    border: 1px solid var(--border-light); border-radius: 12px;
}
.gs-home-ref [dir], .gs-home-ref[dir] { font-family: inherit; }
.gs-home-ref-h { font-size: 1.1rem; line-height: 1.3; font-weight: 700; margin: 0 0 10px; color: var(--text-primary); }
.gs-home-sources { display: grid; gap: 8px 40px; grid-template-columns: repeat(auto-fit, minmax(min(100%, 340px), 1fr)); }
.gs-home-sources, .gs-home-sources a { font-size: .82rem; line-height: 1.6; }
.gs-home-sources { color: var(--text-muted); }
.gs-home-ref-sub { font-size: .9rem; font-weight: 600; color: var(--text-secondary); }
.gs-home-cite { direction: ltr; text-align: left; }
.gs-home-pair { display: grid; gap: 16px; grid-template-columns: repeat(auto-fit, minmax(min(100%, 420px), 1fr)); align-items: start; }
/* The questions are jumped to from the box above; the page's header is fixed over them. */
#home-faq { scroll-margin-top: 96px; }
[data-theme="dark"] a.gs-home-elsewhere-go, [data-theme="dark"] a.gs-home-door-link,
[data-theme="dark"] a.gs-home-more-link, [data-theme="dark"] .gs-home-stat b { color: var(--primary-300); }
@media (max-width: 640px) {
    .gs-home-hero { padding: 22px 14px 16px; }
    .gs-home-title { font-size: 1.4rem; }
    /* The caveat as running text: as a row its icon and its link each took a line of their own. */
    .gs-home-caveat { display: block; }
    .gs-home-caveat > * { display: inline; margin-inline-end: 4px; }
    /* On a phone the button goes under the box, which keeps the row's whole width for its
       placeholder; the other ways go under the button, side by side where they fit. */
    .gs-home-search { flex-wrap: wrap; }
    .gs-home-otherways { width: 100%; justify-content: center; }
    .gs-home-search .q-field { flex: 1 1 100%; max-width: none; }
    .gs-home-search .q-field__control { padding-inline: 12px; }
    .gs-home-search-btn { width: 100%; min-height: 48px; }
    .gs-home-ref { padding: 14px 14px; }
}
"""


#: One of the main tools: a link the browser follows itself (new tab, keyboard, the context
#: menu), not a card with a click handler (web/components/tool_card.py, the About page's too).
_tool_card = tool_card


#: The Text Search card's ways into the search page, each in its mode (web/search_bootstrap.py
#: ``VALID_SEARCH_MODES``; Advanced is ``responsa``, its old name): English label, address.
SEARCH_MODE_LINKS = (
    ('Exact', '/search?mode=exact'),
    ('Variants', '/search?mode=variants'),
    ('Advanced', '/search?mode=responsa'),
)


def _text_search_card():
    """Text Search, the first of the main tools, and under its line the search's three main
    modes, each a link that opens the search page in that mode with an empty box. Its name is
    the link to the search page, stretched over the card (HOME_STYLES), as the AI tools card's
    is, so the modes stay links of their own."""
    with ui.element('div').classes('gs-home-tool').mark('home-search-card') as card:
        ui.icon(tool_icon('search')).props('aria-hidden=true').classes('gs-home-tool-icon')
        with ui.link(target='/search').classes('gs-home-tool-main'):
            h3(tr('Text Search'), classes='gs-home-tool-name')
        ui.label(tr("Words and phrases in the manuscripts' transcriptions")).classes('gs-home-tool-desc')
        with ui.row().classes('gs-home-tool-links gs-home-search-modes items-center').mark('home-search-modes'):
            for label, href in SEARCH_MODE_LINKS:
                ui.link(tr(label), target=href).classes('gs-home-tool-link')
    return card


def _ai_tool_card():
    """AI tools, the last of the main six (once a strip of its own over them). What it says
    is ``web/pages/ai_tools.py::home_card``'s: the launch announcement while one runs, and the
    assistants' own listings as small links, each opening in a new tab. Its name is the link to
    the AI page, stretched over the card (HOME_STYLES), so the listings stay links of their own."""
    from web.pages.ai_tools import home_card
    name, description, announcing, listings = home_card()
    classes = 'gs-home-tool' + (' gs-ai-new' if announcing else '')
    with ui.element('div').classes(classes).mark('home-ai-card') as card:
        ui.icon(tool_icon('ai')).props('aria-hidden=true').classes('gs-home-tool-icon')
        with ui.link(target='/ai').classes('gs-home-tool-main'):
            h3(name, classes='gs-home-tool-name')
        ui.label(description).classes('gs-home-tool-desc gs-home-ai-desc')
        if listings:
            with ui.row().classes('gs-home-tool-links items-center'):
                for label, url in listings:
                    with ui.link(target=url, new_tab=True).classes('gs-home-tool-link').props(
                            'rel="noopener noreferrer"'):
                        ui.label(label)
                        ui.icon('open_in_new', size='14px').props('aria-hidden=true')
    return card


def _more_tools():
    """The side menu's tools that have no card of their own, in its order and on its gates
    (``web/main.py``'s nav_items): Computed Identifications and the Atlas on the predicates of
    their routes (the flag AND the loaded asset), so a flag-ON/asset-missing window offers no
    broken link here either (tests/render_smoke/test_home_teaser_render_smoke.py)."""
    tools = [('/joins-lab', tool_icon('joins'), tr('Joins Lab'))]
    if discovery_available():
        tools.append(('/computed-identifications', tool_icon('computed'), tr('Computed Identifications')))
    if atlas_preview_available():
        tools.append(('/atlas', tool_icon('atlas'), tr('The Genizah Atlas')))
    if WEB_PUZZLE_ENABLED:
        tools.append(('/puzzle', tool_icon('puzzle'), tr('Fragment Puzzle')))
    tools += [('/discoveries', tool_icon('community'), tr('Community')),
              ('/lists', tool_icon('lists'), tr('My Lists'))]
    return tools


def _more_tools_card():
    """More tools: the rest of the side menu's tools, a row across the cards holding a link to
    each, with the menu's icon. The row itself goes nowhere (there is no page of tools); its links
    do."""
    with ui.element('div').classes('gs-home-tool gs-home-more-card').mark('home-more-card') as card:
        ui.icon(tool_icon('more')).props('aria-hidden=true').classes('gs-home-tool-icon')
        h3(tr('More tools'), classes='gs-home-tool-name')
        with ui.element('ul').classes('gs-home-more'):
            for href, icon, name in _more_tools():
                with ui.element('li'):
                    with ui.link(target=href).classes('gs-home-more-link'):
                        ui.icon(icon).props('aria-hidden=true')
                        ui.label(name)
    return card


#: The corpus in numbers, as the hero shows them: (key of web/stats_service.CORPUS_STATS, label).
CORPUS_NUMBERS = (
    ('manuscripts', 'Manuscripts'),
    ('images', 'Images'),
    ('automatic_transcriptions', 'Automatic transcriptions'),
    ('scholarly_transcriptions', 'Scholarly transcriptions'),
    ('catalog_entries', 'Catalog entries'),
)


def _corpus_numbers():
    """The hero's last line: five HARDCODED headline numbers (web/stats_service.CORPUS_STATS),
    a figure over its label. Rendered synchronously -- no async/placeholder/readiness poll, so
    no layout shift. They were a quiet line under the cards; under the search box they say what
    it searches."""
    from web.stats_service import get_corpus_stats
    stats = get_corpus_stats()
    with ui.element('div').classes('gs-home-stats').mark('home-stats'):
        for key, label in CORPUS_NUMBERS:
            ui.html(f'<b>{stats.get(key, 0):,}</b> <span>{html.escape(tr(label))}</span>',
                    sanitize=False).classes('gs-home-stat')


def _onward(label: str) -> str:
    """*label* with the arrow that says "go on" in the page's direction, kept on the label's
    last line (a no-break space), so the arrow never wraps to a line of its own."""
    return f"{label}\u00a0{'←' if is_rtl() else '→'}"


def create_page():
    """Create the home page: one search box with the corpus in numbers under it, two boxes for a
    visitor with no query, the research tools, then the reference sections (sources, about,
    questions)."""
    # Read once: the Data Sources box names Computed Identifications' sources only while that
    # page is served.
    _discovery_ready = discovery_available()
    ui.add_css(TOOL_CARD_STYLES)
    ui.add_css(HOME_STYLES)
    ui.add_css(whats_new_sign.LINE_STYLES)

    with ui.column().classes('w-full max-w-7xl mx-auto gap-4 fade-in').mark('home-page'):

        # === Hero: what the site is, and its one search box ===
        #
        # The page used to offer every destination four times over (a cloud of chips, a rotating
        # carousel, a grid of gradient cards and a row of cards that repeated the menu), with the
        # search box as one item among them. It is what visitors come for -- over 90 days it was
        # used about three times as often as every other entry on the page together -- so it
        # leads, and each tool is offered once below.
        with ui.element('section').classes('gs-home-hero w-full').mark('home-hero'):
            with ui.column().classes('gap-1 items-center').mark('home-hero-text'):
                h1(tr('Dicta Genizah Search: Full-Text Manuscript Search'), classes='gs-home-title')
                ui.label(tr('Search MiDRASH transcriptions across 255,000+ manuscripts: text, variants, parallels, joins, and images')).classes(
                    'gs-home-lead')
                # The OCR caveat, a standing line under the lead. It was once a fixed
                # toast that deleted itself after 30 seconds; "these transcriptions
                # were read by a machine and contain errors" is not news to dismiss
                # but a caveat about every result on the site, as legible on the
                # hundredth visit as on the first. (`ocr_disclaimer_dismissed` is no
                # longer read or written.)
                with ui.row().classes('gs-home-caveat items-center justify-center gap-1 flex-wrap'):
                    ui.icon('psychology').props('aria-hidden=true').classes('text-sm')
                    ui.label(tr('Computer-read manuscripts; expect some reading errors!'))
                    ui.link(tr('Learn more →'), '/about')

            async def _navigate_search():
                # Off the loop: a Latin string with a digit is looked up
                # in the catalogue (MetadataManager.has_shelfmark) before it is searched.
                # A search-mode sign ($ ...) opens /search in its mode; % where
                # the catalogue text search is served (web/catalog_assets.py).
                target = await run.io_bound(
                    home_query_target, hero_search.value, catalogue_has_shelfmark,
                    catalog_served=catalog_available())
                if target:
                    ui.navigate.to(target)

            # One box, three destinations: Hebrew
            # or Arabic text runs a full-text search, a sys_id opens
            # that manuscript, anything else is looked up as a
            # shelfmark by /browse. The routing is
            # `web/home_query.py::home_query_target`. ("Search manuscripts..."
            # was dropped because readers typed shelfmarks into what was
            # then a text-only box; now the
            # box takes them.) The placeholder names all three inputs
            # and a longer one was cut off even on desktop. On a phone the
            # button goes under the box (HOME_STYLES), which leaves the box
            # the row's whole width.
            with ui.row().classes('gs-home-search items-center gap-2'):
                hero_search = ui.input(
                    placeholder=tr('Text, shelfmark or system ID')
                ).classes('flex-grow hero-search-input').props(
                    'outlined rounded data-gs-primary-search'  # "/" jumps here
                ).style(
                    'font-size: 1.1rem; min-width: 0;'
                ).on('keydown.enter', _navigate_search).props('enterkeyhint=search').mark('home-hero-search')
                # The button says what the box searches: the manuscripts' text. A first-time
                # visitor types a title or an author here, which are in the catalogue records and
                # not in the text; the catalogue search is the quiet button beside this one.
                ui.button(
                    tr('Search the text'), icon='search', on_click=_navigate_search
                ).props('unelevated rounded no-caps color=primary').classes('gs-home-search-btn')
                with ui.element('div').classes('gs-home-otherways'):
                    # Pick from the shelf (shelf tree picker, DX10), in the box's own row: type the
                    # manuscript or pick it. For a reader who knows the collection but not the number.
                    # The pick opens in Browse at the place it was picked at; Add to List and Add to
                    # Puzzle beside Open (handoff DX22). Browse's picker: "Open more than one" opens the
                    # ticked ones in Browse's Reading Desk (web/reading_desk_handoff.py), the same kept
                    # choice. Where the tree is not served the button is not drawn.
                    shelf_pick_button(_open_picked_in_browse, props='flat dense no-caps color=primary',
                                      confirm_label=tr('Open'), add_to=True, lists_mgr=lambda: state.lists_mgr,
                                      switch_label=tr('Open more than one'), purpose='reading_desk',
                                      on_several=open_in_reading_desk,
                                      several_label=tr('Open'), limit=desk_choice_limit,
                                      testid='home-shelf-pick')
                    # Search the catalogue: what is in the box (or nothing) as a search of the
                    # catalogue records, /search in its Catalog mode. Drawn only where that search
                    # is served (web/catalog_assets.py), as the mode itself is.
                    if catalog_available():
                        ui.button(
                            tr('Search the catalogue'), icon='library_books',
                            on_click=lambda: ui.navigate.to(catalogue_search_target(hero_search.value)),
                        ).props('flat dense no-caps color=primary data-testid=home-catalogue-search').tooltip(
                            tr(CATALOG_MODE_TIP)).mark('home-catalogue-search')

            # The on-screen Hebrew keyboard (web/hebrew_keyboard.py):
            # the button in the box, the keys under the box's row, as wide as it.
            _hk_panel = hebrew_keyboard.attach(hero_search, hebrew_keyboard.HOME_FIELD, tr)[1]
            _hk_panel.style('max-width: 46rem;')

            # === The corpus in numbers: what the box searches ===
            _corpus_numbers()

        # === What is new, for a reader back after a release ===
        _signs = whats_new_sign.page_signs()
        if _signs is not None:
            _signs.place(lambda: whats_new_sign.home_line(_signs))

        # === Two boxes for a visitor with no query ===
        # Each is a question and two answers, the main one first: what the site has (the Start
        # page, then the video tour of the tools, which is a guide and not part of that page's
        # introduction), and what the Genizah is (the About page, then this page's own
        # questions). Native anchors, so each keeps the browser's keyboard, context-menu and
        # open-in-new-tab behaviour. They were a filled pill and a link inside the hero, and the
        # About page was reached from the caveat's "Learn more" alone.
        with ui.element('div').classes('gs-home-doors w-full').mark('home-doors'):
            with ui.element('section').classes('gs-home-door'):
                ui.icon('explore').props('aria-hidden=true').classes('gs-home-door-icon')
                h2(tr("What's on this website?"), classes='gs-home-door-title')
                with ui.column().classes('gs-home-door-items gap-0'):
                    with ui.link(target='/start').classes('gs-home-door-link gs-home-door-go').props(
                        'data-testid=home-start-cta'
                    ).on(
                        'click',
                        lambda: posthog_capture(
                            'welcome_action_clicked',
                            {
                                'route_id': 'home',
                                'action_id': 'home_start_here',
                                'difficulty': 'introductory',
                            },
                        ),
                    ):
                        ui.label(_onward(tr('Start here to explore the Cairo Genizah')))
                    # The video tour's chapters, on the Start page (web/video_tour.py).
                    with ui.link(target=video_tour.TOUR_PATH).classes('gs-home-door-link').props(
                        'data-testid=home-video-tour'
                    ).on(
                        'click',
                        lambda: posthog_capture(
                            'welcome_action_clicked',
                            {'route_id': 'home', 'action_id': 'home_video_tour', 'difficulty': 'introductory'},
                        ),
                    ):
                        ui.icon('smart_display').props('aria-hidden=true')
                        ui.label(video_tour.words('watch_tour', get_language()))
            with ui.element('section').classes('gs-home-door'):
                ui.icon('info').props('aria-hidden=true').classes('gs-home-door-icon')
                h2(tr('What is the Cairo Genizah?'), classes='gs-home-door-title')
                with ui.column().classes('gs-home-door-items gap-0'):
                    with ui.link(target='/about').classes('gs-home-door-link gs-home-door-go').props(
                        'data-testid=home-about'
                    ).on(
                        'click',
                        lambda: posthog_capture(
                            'welcome_action_clicked',
                            {'route_id': 'home', 'action_id': 'home_about', 'difficulty': 'introductory'},
                        ),
                    ):
                        ui.label(_onward(tr('About the Genizah')))
                    # The questions at the foot of this page (their heading carries the id).
                    with ui.link(target='#home-faq').classes('gs-home-door-link').props(
                            'data-testid=home-faq-link'):
                        ui.icon('help_outline').props('aria-hidden=true')
                        ui.label(tr('Frequently Asked Questions'))

        # === Research tools: a card each for the main six, and a row for the rest ===
        # The three ways to a manuscript first (its text, its catalogue record, its shelf), then
        # Browse by Identification, Parallels Search and AI tools, then More tools across the
        # row. Text Search also offers its three main modes (Exact, Variants, Advanced). More
        # tools is the side menu's other tools, gated as
        # the menu gates them (Computed Identifications and the Atlas on the predicates of their
        # routes), so that a flag-ON/asset-missing window never offers a broken link
        # (tests/render_smoke/test_home_teaser_render_smoke.py). Catalogue Search is drawn where
        # the catalogue search is served (web/catalog_assets.py), as the hero's quiet button is.
        h2(tr('Research Tools'), classes='gs-home-h2 mt-2')
        with ui.element('div').classes('gs-home-tools w-full').mark('home-tools'):
            _text_search_card()
            if catalog_available():
                _tool_card(catalogue_search_target(''), tool_icon('catalogue'), tr('Catalogue Search'),
                           tr('Titles and descriptions in the catalogue records')).mark('home-catalogue-card')
            _tool_card('/browse', tool_icon('shelf'), tr('Browse by Shelfmark'),
                       tr('Navigate through manuscript pages'))
            _tool_card('/catalog-browse', tool_icon('identification'), tr('Browse by Identification'),
                       tr('Manuscripts by domain, author or work'))
            _tool_card('/parallels', tool_icon('parallels'), tr('Parallels Search'),
                       tr('Enter a long text and find parallel texts in the Genizah'))
            _ai_tool_card()
            _more_tools_card()
        # MiDRASH's search of full manuscripts, on MiDRASH's own site: a line under the cards,
        # labelled as another site's (web/components/midrash_link.py; off with
        # MIDRASH_MSS_LINKS_ENABLED=0). Not in the hero, whose box is this site's own search, and
        # not a card among this site's tools.
        midrash_link.home_line()

        # === Recently viewed: for a signed-in reader who has some ===
        # An anonymous visitor has no recent items (sweep C2), and a signed-in reader may have
        # none; an empty box told both nothing. The card is drawn hidden and shown once there
        # are items to put in it. It comes after everything a visitor acts on, so showing it
        # moves only the reference sections below.
        if GlobalAuthState.is_logged_in():
            recent_card = ui.card().classes('w-full p-4').mark('home-recent')
            recent_card.set_visibility(False)
            with recent_card:
                with ui.row().classes('w-full items-center justify-between mb-3'):
                    h2(tr('Recent Activity'), classes='text-lg font-bold', style='color: var(--text-primary);')
                    ui.button(tr('View All'), icon='arrow_back' if is_rtl() else 'arrow_forward').props('flat dense').on(
                        'click', js_handler=go_to_js('/lists')
                    )
                recent_container = ui.row().classes('w-full gap-3 flex-wrap')

            def render_recent(recent_items):
                recent_container.clear()
                shown = 0
                with recent_container:
                    for item in recent_items:
                        item_id = item.get('item_id', '')
                        sys_id = item.get('sys_id', '')

                        # Parse sys_id from item_id if needed (format: sys_id::fl::xxx or sys_id::img::xxx)
                        if not sys_id and item_id:
                            if '::' in item_id:
                                sys_id = item_id.split('::')[0]
                            else:
                                sys_id = item_id

                        if not sys_id:
                            continue

                        # Get metadata
                        shelfmark = item.get('shelfmark') or item.get('shelfmark_override') or 'Unknown'
                        title = item.get('title', '')

                        # Enrich from metadata manager
                        if (not shelfmark or shelfmark == 'Unknown') and state.meta_mgr:
                            shelf_temp, title_temp = state.meta_mgr.get_meta_for_id(sys_id)
                            if shelf_temp:
                                shelfmark = shelf_temp
                            if not title and title_temp:
                                title = title_temp

                        shown += 1
                        with ui.card().classes('p-4 min-w-48 cursor-pointer hover:shadow-md transition-all').props(
                            'role=button tabindex=0'
                        ).on('click', js_handler=go_to_js(f'/browse?sys_id={sys_id}')).on('keydown.enter', js_handler=go_to_js(f'/browse?sys_id={sys_id}')).on('keydown.space', js_handler=go_to_js(f'/browse?sys_id={sys_id}')):
                            ui.label(shelfmark).classes('font-semibold truncate').style(
                                'color: var(--primary-700); max-width: 180px;'
                            )
                            if title:
                                ui.label(title).classes('text-xs truncate').style(
                                    'color: var(--text-muted); max-width: 180px; direction: rtl;'
                                )
                recent_card.set_visibility(shown > 0)

            async def _deferred_load_recent():
                # Previously `await load_recent()` on a plain `def`: the body ran
                # to completion ON the event loop (blocking every other request --
                # uvicorn runs a single worker) and then raised
                # `TypeError: object NoneType can't be used in 'await' expression`,
                # swallowed by a bare `except Exception: pass`, so genuine load
                # failures were invisible too.
                #
                # Now split: build the authenticated client HERE, on the loop
                # (where the NiceGUI request context exists), do the blocking read
                # in a worker, then render back on the loop. The explicit client is
                # mandatory -- `run.io_bound` goes through `loop.run_in_executor`,
                # which does not propagate contextvars, so a worker calling
                # `get_user_client()` itself would degrade to anonymous and
                # `recent_items` (`TO authenticated`, user-scoped) would return
                # ZERO rows: an empty "Recently viewed" for a logged-in user.
                await asyncio.sleep(0.3)
                try:
                    if not GlobalAuthState.is_logged_in():
                        # Sweep C2: no recents for anonymous visitors.
                        if not client_gone(recent_container):
                            render_recent([])
                        return
                    if not state.lists_mgr:
                        return
                    # Resolve the auth decision HERE, on the loop, and pass it in.
                    # Passing only `client` is not enough: the method otherwise
                    # re-derives auth itself via GlobalAuthState -> safe_user_get,
                    # which has no UI context in the worker, reads as logged-OUT,
                    # and returns nothing: empty recents for a signed-in user.
                    lists_mgr = state.lists_mgr
                    is_authed = lists_mgr.is_authenticated
                    reader_user_id = lists_mgr.user_id if is_authed else None
                    reader_client = get_user_client() if is_authed else None
                    recent_items = await run.io_bound(
                        lists_mgr.get_items_in_list_sync,
                        'recent',  # literal sentinel: resolves without any storage read
                        client=reader_client,
                        is_authenticated=is_authed,
                        user_id=reader_user_id,
                    )
                    if recent_items is None:
                        return  # app shutting down mid-flight
                    if client_gone(recent_container):
                        return  # user navigated away while we were fetching
                    render_recent(recent_items[:6])
                except RuntimeError as e:
                    # NiceGUI raises RuntimeError when mutating a torn-down client.
                    logger.debug("recent-items render skipped (client gone): %s", e)
                except Exception as e:
                    logger.warning("deferred recent-items load failed: %s", e, exc_info=False)
                    recent_card.set_visibility(True)
                    show_load_error(recent_container)
            asyncio.ensure_future(_deferred_load_recent())

        # "System Status" (index sizes, the Lab index) is not on this page: Settings shows it to
        # admins (web/pages/settings.py::_status_section).

        # === Credits Section ===
        # Every source the site draws on, each with a line on what the site has from it: the
        # transcriptions and how to cite them on one side, the other sources on the other.
        with ui.element('section').classes('gs-home-ref w-full mt-3'):
            # Changed to H3
            h3(tr('Data Sources'), classes='gs-home-ref-h')
            with ui.element('div').classes('gs-home-sources'):
                with ui.column().classes('gap-1'):
                    ui.label(tr('Transcriptions provided by the MiDRASH Project')).classes('gs-home-ref-sub')
                    # Citation
                    ui.label(tr('Citation:')).classes('font-semibold')
                    ui.label('Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., Shmidman, A., Lavee, M., Siew, T., Raziel Kretzmer, V., Vasyutinsky Shapira, D., Olszowy-Schlanger, J., & Gila, Y. (2025). MiDRASH Automatic Transcriptions of the Cairo Geniza Fragments [Data set]. Zenodo.').classes('gs-home-cite')
                    # Zenodo link
                    ui.link('https://doi.org/10.5281/zenodo.17734473', 'https://doi.org/10.5281/zenodo.17734473',
                            new_tab=True).classes('gs-home-cite').style('color: var(--primary-600); text-decoration: none;')
                    # License
                    ui.label(tr('Licensed under CC BY 4.0'))
                    # MiDRASH-Dicta, while it is served
                    for _line in served_reading_lines(get_language()):
                        ui.label(_line)     # not gs-home-cite, whose left-to-right scrambles the Hebrew
                with ui.column().classes('gap-1'):
                    # The other sources, as README.md's "Credits & Data" lists them.
                    ui.label(tr('Catalogue data, images and texts')).classes('gs-home-ref-sub')
                    for _names, _detail in data_sources(_discovery_ready):
                        ui.html(_data_source_html(_names, _detail), sanitize=False)

        # === SEO content + FAQ, at the bottom of the page ===
        # One block per UI language (no longer rendering both side-by-side).
        # The matching FAQPage JSON-LD in web/main.py:dashboard_page() is
        # also lang-gated so the Q&A text on the page matches the
        # structured-data payload byte-for-byte (Google rich-result rule).
        _is_he = is_rtl()
        with ui.element('div').classes('gs-home-pair w-full mt-3'):
            with ui.element('section').classes('gs-home-ref'):
                if _is_he:
                    ui.html(
                        '''
<div lang="he" dir="rtl" style="text-align: right; color: var(--text-secondary); font-size: 0.95rem; line-height: 1.7;">
  <h2 style="color: var(--text-primary); font-size: 1.1rem; font-weight: 700; margin: 0 0 0.5rem 0;">על אודות אתר הגניזה של דיקטה</h2>
  <p style="margin: 0;">
    אתר הגניזה של דיקטה הוא מרכז מחקר רב עוצמה עם תעתיקים, תמונות ומידע של 255,000 קטעי כתבי יד מ<a href="https://he.wikipedia.org/wiki/%D7%92%D7%A0%D7%99%D7%96%D7%AA_%D7%A7%D7%94%D7%99%D7%A8" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">גניזת קהיר</a>.
    הגניזה הקהירית התגלתה בסוף המאה ה-19 בעליית הגג של בית הכנסת בן-עזרא בפוסטאט (קהיר העתיקה),
    והיא כוללת למעלה מ-350,000 קטעי כתבי יד בעברית, בארמית ובערבית-יהודית שמתוארכים מן המאה השמינית ועד המאה התשע-עשרה:
    תנ"ך, תלמוד, ספרות חז"ל, הלכה, פילוסופיה, תפילה, פיוט, מסמכים רשמיים, מכתבים, מדע, מאגיה ועוד.
    האתר משלב תעתיקים אוטומטיים שהופקו על ידי <a href="https://www.midrash.eu" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">פרויקט MiDRASH</a> בתמיכת האיחוד האירופי,
    תמונות באיכות גבוהה מ<a href="https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">אתר &quot;כתיב&quot;</a> של הספרייה הלאומית של ישראל ומספריות ברחבי העולם,
    ומידע קטלוגי ממקורות מגוונים, בראשם <a href="https://fjms.genizah.org/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">פרויקט הגניזה של פרידברג</a>, אתר &quot;כתיב&quot;,
    <a href="https://geniza.princeton.edu/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">פרויקט הגניזה של פרינסטון</a>, ספריות <a href="https://www.lib.cam.ac.uk/collections/departments/taylor-schechter-genizah-research-unit" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">קמברידג&apos;</a>, <a href="https://digital.bodleian.ox.ac.uk/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">אוקספורד</a>, <a href="https://www.library.manchester.ac.uk/resources/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">מנצ&apos;סטר</a>, <a href="https://www.jtsa.edu/library-special-collections/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">בית המדרש לרבנים באמריקה</a> ועוד.
    ניתן לחפש חופשי בטקסט המלא של הקורפוס, לדפדף בקטעים יחד עם הצילומים,
    לזהות מקבילות לטקסטים ידועים ולמצוא צירופים חדשים בין קטעים, ולשתף תגליות עם קהילת החוקרים.
    התעתיקים האוטומטיים כוללים שיבושים רבים, ועל כן מומלץ להשתמש בחיפוש מתקדם בצורות שונות:
    וריאנטים לחילופים נפוצים בין אותיות, ובו גם מקורב לחילופים חופשיים,
    וחיפוש מתקדם בעזרת מצב סגנון פרויקט השו&quot;ת או ביטוי רגולרי.
  </p>
</div>
''',
                        sanitize=False,
                    )
                else:
                    ui.html(
                        '''
<div lang="en" dir="ltr" style="text-align: left; color: var(--text-secondary); font-size: 0.95rem; line-height: 1.7;">
  <h2 style="color: var(--text-primary); font-size: 1.1rem; font-weight: 700; margin: 0 0 0.5rem 0;">About Dicta Genizah Search</h2>
  <p style="margin: 0;">
    Dicta Genizah Search is a powerful research hub with transcriptions, images, and metadata for 255,000 manuscript fragments from the <a href="https://en.wikipedia.org/wiki/Cairo_Geniza" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Cairo Genizah</a>.
    The Cairo Genizah was discovered in the late 19th century in the attic of the Ben Ezra Synagogue in Fustat (Old Cairo),
    and contains over 350,000 manuscript fragments in Hebrew, Aramaic, and Judeo-Arabic dated from the 8th through the 19th centuries:
    Bible, Talmud, rabbinic literature, halakhah, philosophy, prayer, piyyut, official documents, letters, science, magic, and more.
    The site combines automatic transcriptions produced by the <a href="https://www.midrash.eu" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">MiDRASH Project</a> with support from the European Union,
    high-resolution images from the National Library of Israel&apos;s <a href="https://www.nli.org.il/en/discover/manuscripts/hebrew-manuscripts" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">&quot;Ktiv&quot; website</a> and from libraries around the world,
    and catalog metadata from diverse sources, chief among them the <a href="https://fjms.genizah.org/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Friedberg Genizah Project</a>, the &quot;Ktiv&quot; website,
    the <a href="https://geniza.princeton.edu/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Princeton Geniza Project</a>, and the libraries of <a href="https://www.lib.cam.ac.uk/collections/departments/taylor-schechter-genizah-research-unit" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Cambridge</a>, <a href="https://digital.bodleian.ox.ac.uk/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Oxford</a>, <a href="https://www.library.manchester.ac.uk/resources/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Manchester</a>, the <a href="https://www.jtsa.edu/library-special-collections/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Jewish Theological Seminary</a>, and others.
    You can run full-text search across the corpus, browse fragments alongside their images,
    identify parallels to known texts and find new joins between fragments, and share discoveries with the research community.
    The automatic transcriptions contain many errors, so it is recommended to use advanced search in various forms:
    Variants for common letter swaps, with its Fuzzy choice for free substitutions,
    and advanced search using Responsa-Project-style mode or regular expressions.
  </p>
</div>
''',
                        sanitize=False,
                    )

            with ui.element('section').classes('gs-home-ref'):
                if _is_he:
                    ui.html(
                        '''
<h2 id="home-faq" lang="he" dir="rtl" style="color: var(--text-primary); font-size: 1.1rem; font-weight: 700; margin: 0 0 0.75rem 0; text-align: right;">שאלות נפוצות</h2>
<div lang="he" dir="rtl" style="color: var(--text-secondary); font-size: 0.95rem; line-height: 1.7; text-align: right;">
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">מהי גניזת קהיר?</summary>
    <p style="margin: 0.5rem 0 0 0;"><a href="https://he.wikipedia.org/wiki/%D7%92%D7%A0%D7%99%D7%96%D7%AA_%D7%A7%D7%94%D7%99%D7%A8" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">גניזת קהיר</a> היא אוסף של למעלה מ-350,000 קטעי כתבי יד יהודיים שהתגלה בסוף המאה ה-19 בעליית הגג של בית הכנסת בן-עזרא בפוסטאט (קהיר העתיקה). האוסף משתרע מן המאה השמינית ועד המאה התשע-עשרה וכולל תנ"ך, תלמוד, ספרות חז"ל, הלכה, פילוסופיה, תפילה, פיוט, מסמכים רשמיים, מכתבים, מדע, מאגיה ועוד, בעברית, בארמית ובערבית-יהודית.</p>
  </details>
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">מה מציע אתר הגניזה של דיקטה?</summary>
    <p style="margin: 0.5rem 0 0 0;">מרכז מחקר עם תעתיקים אוטומטיים, תמונות באיכות גבוהה ומידע קטלוגי ל-255,000 קטעי גניזה. ניתן לחפש חופשי בטקסט המלא של הקורפוס, לדפדף בקטעים יחד עם הצילומים, לזהות מקבילות לטקסטים ידועים, למצוא צירופים חדשים בין קטעים, ולשתף תגליות עם קהילת החוקרים.</p>
  </details>
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">מהיכן באים התעתיקים?</summary>
    <p style="margin: 0.5rem 0 0 0;">התעתיקים מופקים אוטומטית על ידי <a href="https://www.midrash.eu" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">פרויקט MiDRASH</a> (בתמיכת האיחוד האירופי), מנוע קריאת-מכונה שאומן על כתבי יד עבריים מימי הביניים. כיוון שמדובר בתעתוק ממוחשב, ישנם שיבושים רבים. מומלץ להשתמש במצבי חיפוש מתקדמים: וריאנטים לחילופים נפוצים בין אותיות, מקורב לחילופים חופשיים, וחיפוש מתקדם (בסגנון פרויקט השו"ת, או בביטוי רגולרי) לשליטה מדויקת יותר.</p>
  </details>
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">מהיכן באים התמונות והמידע הקטלוגי?</summary>
    <p style="margin: 0.5rem 0 0 0;">תמונות באיכות גבוהה מגיעות מ<a href="https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">אתר "כתיב"</a> של הספרייה הלאומית של ישראל ומספריות ברחבי העולם. המידע הקטלוגי נשאב ממקורות מגוונים, בראשם <a href="https://fjms.genizah.org/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">פרויקט הגניזה של פרידברג</a> (FGP), אתר "כתיב", <a href="https://geniza.princeton.edu/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">פרויקט הגניזה של פרינסטון</a> (PGP), וספריות <a href="https://www.lib.cam.ac.uk/collections/departments/taylor-schechter-genizah-research-unit" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">קמברידג'</a>, <a href="https://digital.bodleian.ox.ac.uk/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">אוקספורד</a>, <a href="https://www.library.manchester.ac.uk/resources/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">מנצ'סטר</a>, <a href="https://www.jtsa.edu/library-special-collections/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">בית המדרש לרבנים באמריקה</a> (JTS) ועוד.</p>
  </details>
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">האם השימוש באתר הגניזה של דיקטה חופשי?</summary>
    <p style="margin: 0.5rem 0 0 0;">כן. גם יישום הרשת ב-genizahsearch.com וגם יישום שולחן העבודה ל-Windows המיועד להורדה הם חופשיים לשימוש אקדמי, חינוכי ומחקרי-אישי. השימוש בתעתיקים שבפרויקט זה מחייב ציטוט של פרסום MiDRASH הנזכר לעיל (<a href="https://doi.org/10.5281/zenodo.17734473" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">https://doi.org/10.5281/zenodo.17734473</a>) ברישיון CC BY 4.0. התמונות מסופקות על ידי הספריות המקוריות וכפופות לרישיון הרלוונטי.</p>
  </details>
  <details style="margin-bottom: 0; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">מי יצר את האתר?</summary>
    <p style="margin: 0.5rem 0 0 0;">האתר נוצר על ידי הלל גרשוני, בתמיכת <a href="https://dicta.org.il/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">דיקטה</a>. ניתן ליצור עמו קשר בכתובת <a href="mailto:gershuni@gmail.com" style="color: var(--primary-700); text-decoration: underline;">gershuni@gmail.com</a>.</p>
  </details>
</div>
''',
                        sanitize=False,
                    )
                else:
                    ui.html(
                        '''
<h2 id="home-faq" lang="en" style="color: var(--text-primary); font-size: 1.1rem; font-weight: 700; margin: 0 0 0.75rem 0;">Frequently Asked Questions</h2>
<div lang="en" dir="ltr" style="color: var(--text-secondary); font-size: 0.95rem; line-height: 1.7;">
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">What is the Cairo Genizah?</summary>
    <p style="margin: 0.5rem 0 0 0;">The <a href="https://en.wikipedia.org/wiki/Cairo_Geniza" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Cairo Genizah</a> is a collection of over 350,000 Jewish manuscript fragments discovered in the late 19th century in the attic of the Ben Ezra Synagogue in Fustat (Old Cairo). It spans the 8th through 19th centuries and includes Bible, Talmud, rabbinic literature, halakhah, philosophy, prayer, piyyut, documentary materials, letters, science, magic, and more, in Hebrew, Aramaic, and Judeo-Arabic.</p>
  </details>
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">What does Dicta Genizah Search provide?</summary>
    <p style="margin: 0.5rem 0 0 0;">A research hub with automatic transcriptions, high-resolution manuscript images, and catalog metadata for 255,000 Cairo Genizah fragments. Users can run full-text search across the corpus, browse fragments alongside their images, identify parallels to known texts, find new joins between fragments, and share discoveries with the research community.</p>
  </details>
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">Where do the transcriptions come from?</summary>
    <p style="margin: 0.5rem 0 0 0;">The transcriptions are produced automatically by the <a href="https://www.midrash.eu" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">MiDRASH Project</a> (supported by the European Union), a machine-reading pipeline trained on medieval Hebrew manuscripts. Because they are computer-generated, they contain many reading errors. We recommend using advanced search modes: Variants for common letter swaps, Fuzzy for free substitutions, and Responsa-Project-style or regular-expression search for finer control.</p>
  </details>
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">Where do the images and metadata come from?</summary>
    <p style="margin: 0.5rem 0 0 0;">High-resolution images come from the National Library of Israel&apos;s <a href="https://www.nli.org.il/en/discover/manuscripts/hebrew-manuscripts" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">&quot;Ktiv&quot; website</a> and from libraries around the world. Catalog metadata is drawn from diverse sources, chief among them the <a href="https://fjms.genizah.org/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Friedberg Genizah Project</a> (FGP), the &quot;Ktiv&quot; website, the <a href="https://geniza.princeton.edu/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Princeton Geniza Project</a> (PGP), and the libraries of <a href="https://www.lib.cam.ac.uk/collections/departments/taylor-schechter-genizah-research-unit" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Cambridge</a>, <a href="https://digital.bodleian.ox.ac.uk/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Oxford</a>, <a href="https://www.library.manchester.ac.uk/resources/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Manchester</a>, the <a href="https://www.jtsa.edu/library-special-collections/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Jewish Theological Seminary</a> (JTS), and others.</p>
  </details>
  <details style="margin-bottom: 0.5rem; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">Is Dicta Genizah Search free to use?</summary>
    <p style="margin: 0.5rem 0 0 0;">Yes. The web application at genizahsearch.com and the downloadable Windows desktop application are both free for academic, educational, and personal research use. Using the transcriptions in this project requires citing the above-mentioned MiDRASH publication (<a href="https://doi.org/10.5281/zenodo.17734473" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">https://doi.org/10.5281/zenodo.17734473</a>) under the CC BY 4.0 License. The images are provided by the original libraries and are subject to the relevant license.</p>
  </details>
  <details style="margin-bottom: 0; padding: 0.5rem 0.75rem; border: 1px solid var(--border-light); border-radius: 6px;">
    <summary style="cursor: pointer; font-weight: 600; color: var(--text-primary);">Who created this website?</summary>
    <p style="margin: 0.5rem 0 0 0;">The website was created by Hillel Gershuni, with the support of <a href="https://dicta.org.il/" target="_blank" rel="noopener noreferrer" style="color: var(--primary-700); text-decoration: underline;">Dicta</a>. Feel free to contact him at <a href="mailto:gershuni@gmail.com" style="color: var(--primary-700); text-decoration: underline;">gershuni@gmail.com</a>.</p>
  </details>
</div>
''',
                        sanitize=False,
                    )
