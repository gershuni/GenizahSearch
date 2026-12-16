# -*- coding: utf-8 -*-
"""
Research Dashboard - Dicta Genizah Search

A professional research dashboard providing:
- Quick access to all research tools
- Real-time statistics
- Recent activity tracking
- Quick search capabilities
"""

import asyncio
import html
import logging

from nicegui import run, ui
from web.state import state
from web.supabase_client import get_user_client
from web.auth_state import GlobalAuthState
from web.client_guard import client_gone, show_load_error
from web.client_nav import go_to_js
from web.translations import tr, is_rtl, get_language
from web.components.typography import h1, h2, h3
from web.atlas_assets import atlas_preview_available
from web.discovery_assets import discovery_available
from web.analytics import posthog_capture
from web.home_query import catalogue_has_shelfmark, home_query_target
from web.catalog_assets import catalog_available
from web import hebrew_keyboard, video_tour
from web.components.shelf_pick import browse_url_for_pick, shelf_pick_button
from web.components import midrash_link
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

def create_page():
    """Create the research dashboard home page."""
    page_client = ui.context.client
    # Take one readiness snapshot for every homepage entry point. This keeps
    # chips, announcements, carousel slides, and tool cards in agreement if a
    # feature is disabled or its startup asset fails validation.
    _discovery_ready = discovery_available()
    _atlas_ready = atlas_preview_available()

    with ui.column().classes('w-full max-w-7xl mx-auto gap-2 fade-in'):

        # The OCR caveat used to be a FIXED-POSITION TOAST here, with its own
        # close button and a 30-second self-destruct. It is now an inline line
        # inside the hero (see below), for two reasons:
        #
        # 1. It was one of four overlays a first visit stacked on this page
        #    (this, the What's New toast, the citation footer, and a blocking
        #    citation modal) — popup overload. Removing it removes an overlay
        #    AND a close button.
        # 2. A toast that deletes itself after 30 seconds, permanently, is the
        #    wrong shape for this particular sentence. "These transcriptions
        #    were read by a machine and contain errors" is not news to be
        #    dismissed; it is a standing caveat about every result on the site,
        #    and it should be legible on the hundredth visit as on the first.
        #
        # Consequence, stated plainly: `ocr_disclaimer_dismissed` is no longer
        # read or written, and the caveat can no longer be dismissed. That is
        # deliberate — it costs one line of the hero and no page area at all.

        # === Hero Section (compact) ===
        with ui.element('div').classes('w-full px-5 py-2').style(
            'background: var(--bg-tertiary); border: 1px solid var(--border-light); border-radius: 8px;'
        ):
            with ui.row().classes('w-full items-center justify-between gap-4 flex-wrap'):
                # THE TEXT COLUMN NEEDS A REAL MINIMUM, not `flex-1 min-w-0`.
                #
                # `flex-1 min-w-0` says this column may shrink to NOTHING, so the
                # row's min-content width was the STATS' width alone -- the line
                # therefore never overflowed, `flex-wrap` never fired on a phone,
                # and the stats kept their full intrinsic width while the title
                # was squeezed into the leftover ~140px: one word per line, beside
                # a tall empty gap that `items-center` then centred the short
                # stats row against. That gap was the reported bug; the wrapping
                # was its cause, not stray padding.
                #
                # A floor is what lets `flex-wrap` do its job: below it the two
                # items cannot share a line, so the stats drop to their own row
                # and the text gets the full width. `min()` is load-bearing -- a
                # bare `min-width: 20rem` would overflow a 320px viewport, which
                # is the defect this would otherwise trade for.
                with ui.column().classes('gap-1').style(
                    'flex: 1 1 20rem; min-width: min(100%, 20rem);'
                ).mark('home-hero-text'):
                    h1(tr('Dicta Genizah Search: Full-Text Manuscript Search'),
                       classes='text-lg font-bold',
                       style='color: var(--text-primary); margin: 0;')
                    ui.label(tr('Search MiDRASH transcriptions across 255,000+ manuscripts: text, variants, parallels, joins, and images')).classes(
                        'text-sm'
                    ).style('color: var(--text-secondary);')
                    # The OCR caveat, inline — replaces the fixed toast that
                    # used to float over this page (see the note at the top of
                    # create_page). Muted, one line, always present.
                    with ui.row().classes('items-center gap-1 flex-wrap'):
                        ui.icon('psychology').classes('text-sm').style('color: var(--text-muted);')
                        ui.label(tr('Computer-read manuscripts; expect some reading errors!')).classes(
                            'text-xs'
                        ).style('color: var(--text-muted);')
                        ui.link(tr('Learn more →'), '/about').classes('text-xs').style(
                            'color: var(--primary-600); text-decoration: none;')

                # Inline stats. `flex-wrap` so the two stats stack rather than
                # overflow once they have a narrow line to themselves.
                with ui.row().classes('items-center gap-4 flex-wrap'):
                    def mini_stat(icon, value_fn, label):
                        with ui.row().classes('items-center gap-1'):
                            ui.icon(icon).classes('text-base').style('color: var(--primary-600);')
                            val_label = ui.label('...').classes('text-sm font-bold').style('color: var(--text-primary); min-width: 3.5rem; display: inline-block;')
                            ui.label(label).classes('text-xs').style('color: var(--text-muted);')

                            def refresh():
                                if state.is_ready():
                                    val_label.text = str(value_fn())

                            async def _deferred_refresh():
                                await asyncio.sleep(0.1)
                                try:
                                    refresh()
                                except Exception:
                                    pass  # Deferred UI refresh failed; home page still usable
                            asyncio.ensure_future(_deferred_refresh())

                    def get_doc_count():
                        if state.searcher and state.searcher.searcher:
                            return f"{state.searcher.searcher.num_docs:,}"
                        return "0"

                    def get_list_count():
                        # Sweep C2: anonymous visitors have no lists. Runs in an
                        # ensure_future task, so it must only return a number.
                        if not GlobalAuthState.is_logged_in():
                            return 0
                        return len(state.lists_mgr.get_all_lists()) if state.lists_mgr else 0

                    mini_stat('library_books', get_doc_count, tr('Pages'))
                    mini_stat('star', get_list_count, tr('Lists'))

        # === Hero Search Bar ===
        with ui.element('div').classes('w-full px-5 py-3 mt-1').style(
            'background: var(--bg-tertiary); border: 1px solid var(--border-light); border-radius: 8px;'
        ):
            with ui.row().classes('w-full justify-center'):
                with ui.row().classes('items-center gap-2').style(
                    'max-width: 600px; width: 100%;'
                ):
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
                    # and fits the box on a 360px phone; a longer one was cut
                    # off even on desktop.
                    hero_search = ui.input(
                        placeholder=tr('Text, shelfmark or system ID')
                    ).classes('flex-grow hero-search-input').props(
                        'outlined rounded dense data-gs-primary-search'  # "/" jumps here
                    ).style(
                        'font-size: 1.1rem;'
                    ).on('keydown.enter', _navigate_search).mark('home-hero-search')
                    ui.button(
                        icon='search',
                        on_click=_navigate_search
                    ).props(f'round color=primary aria-label="{tr("Search")}"').style('width: 44px; height: 44px;')

            # The on-screen Hebrew keyboard (web/hebrew_keyboard.py):
            # the button in the box, the keys under the box's row, as wide as it.
            with ui.row().classes('w-full justify-center'):
                _hk_panel = hebrew_keyboard.attach(hero_search, hebrew_keyboard.HOME_FIELD, tr)[1]
                _hk_panel.style('max-width: 600px;')

            # Pick from the shelf (shelf tree picker, DX10): for a reader who knows the collection
            # but not the number. The pick opens in Browse at the place it was picked at; Add to List
            # and Add to Puzzle beside Open (handoff DX22). Browse's picker: "Open more than one" opens
            # the ticked ones in Browse's Reading Desk (web/reading_desk_handoff.py), the same kept choice.
            with ui.row().classes('w-full justify-center'):
                shelf_pick_button(_open_picked_in_browse, props='flat dense no-caps color=primary',
                                  confirm_label=tr('Open'), add_to=True, lists_mgr=lambda: state.lists_mgr,
                                  switch_label=tr('Open more than one'), purpose='reading_desk',
                                  on_several=open_in_reading_desk,
                                  several_label=tr('Open'), limit=desk_choice_limit,
                                  testid='home-shelf-pick')
            # MiDRASH's search of full manuscripts on MiDRASH's own site: a plain line, not a card
            # among this site's tools (web/components/midrash_link.py; off with
            # MIDRASH_MSS_LINKS_ENABLED=0).
            midrash_link.home_line()
            # A first-class escape hatch for the many visitors who arrive
            # curious about the Genizah but without a query in mind.  This is
            # a native anchor (rather than a click-only card), so it keeps the
            # browser's keyboard, context-menu, and open-in-new-tab behavior.
            with ui.row().classes('w-full justify-center items-center gap-3 flex-wrap mt-3'):
                with ui.link(target='/start').classes(
                    'no-underline inline-flex items-center justify-center gap-2 px-5 py-2'
                ).props('data-testid=home-start-cta').style(
                    'min-height: 44px; border-radius: 999px; '
                    'background: var(--primary-700); color: var(--text-inverse); font-weight: 600;'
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
                    ui.icon('explore').props('aria-hidden=true').classes('text-lg')
                    ui.label(tr("What's on this website? Start here to explore the Cairo Genizah"))
                # The video tour's chapters, on the Start page (web/video_tour.py): lighter than
                # "Start here", which stays the main way in.
                with ui.link(target=video_tour.TOUR_PATH).classes(
                    'no-underline inline-flex items-center justify-center gap-2 px-5 py-2'
                ).props('data-testid=home-video-tour').style(
                    'min-height: 44px; border-radius: 999px; '
                    'border: 1px solid var(--primary-700); color: var(--primary-700); font-weight: 600;'
                ).on(
                    'click',
                    lambda: posthog_capture(
                        'welcome_action_clicked',
                        {'route_id': 'home', 'action_id': 'home_video_tour', 'difficulty': 'introductory'},
                    ),
                ):
                    ui.icon('smart_display').props('aria-hidden=true').classes('text-lg')
                    ui.label(video_tour.words('watch_tour', get_language()))

        from web.pages.ai_tools import create_ai_card
        create_ai_card()

        # === Capability Chips (clickable) ===
        with ui.row().classes('w-full justify-center gap-2 flex-wrap mt-1 px-2'):
            _chips = [
                ('text_fields', tr('Free Text Search'), '/search', None),
                ('spellcheck', tr('Spelling Variants'), '/search?mode=variants', None),
                ('compare_arrows', tr('Parallel Detection'), '/parallels', None),
                ('hub', tr('Advanced Search (Responsa style)'), '/search?mode=responsa', None),
                ('terminal', tr('Regex Search'), '/search?mode=Regex', None),
                ('image', tr('Images + Text'), '/browse', None),
                ('category', tr('Browse by Identification'), '/catalog-browse', None),
            ]
            if _discovery_ready:
                _chips.append((
                    'travel_explore', tr('Computed Identifications'),
                    '/computed-identifications', 'home-chip-computed',
                ))
            if _atlas_ready:
                _chips.append((
                    'public', tr('The Visual Genizah Atlas'), '/atlas', 'home-chip-atlas',
                ))
            _chips.extend([
                ('lightbulb', tr('Community'), '/discoveries', None),
                ('computer', tr('Downloadable App'), '/download', None),
            ])
            for icon_name, label, href, marker in _chips:
                chip = ui.row().classes('items-center gap-1 px-2 py-1 cursor-pointer hover:shadow-sm transition-all').style(
                    'border: 1px solid var(--border-light); border-radius: 16px; background: var(--bg-tertiary);'
                ).on('click', js_handler=go_to_js(href))
                if marker:
                    chip.mark(marker)
                with chip:
                    ui.icon(icon_name).classes('text-sm').style('color: var(--primary-600);')
                    ui.label(label).classes('text-xs').style('color: var(--text-secondary);')

        #: The count-free blurb. Still live after the promo cards were removed:
        #: the carousel slide and the Research Tools card both render it. Its
        #: COUNTED variant went with the cards, and with it the homepage's only
        #: read of the discovery artifact.
        #:
        #: DELIBERATELY CLAIM-FREE: no precision percentage, no interval, no
        #: accuracy rate. MATCH-framing ("has matched"), never assertion-framing.
        _DISCOVERY_BLURB_PLAIN = (
            'Software has matched Genizah fragments to works we already know. '
            'Use it to look for new witnesses to a text you study — and judge '
            'each match yourself.')

        # The two big BETA ANNOUNCEMENT CARDS -- Computed Identifications and
        # the Visual Genizah Atlas -- are not shown here: the promotional phase
        # is over.
        #
        # Both surfaces KEEP their other homepage entry points, which is why
        # this is a de-promotion and not a withdrawal: each still has a
        # capability chip (`home-chip-computed`, `home-chip-atlas`), a carousel
        # slide (`home-carousel-computed`, `home-carousel-atlas`) and a card in
        # the Research Tools grid, all still gated on the same availability
        # predicates.
        #
        # ONE CONSEQUENCE WORTH KNOWING: `_fill_discovery_count` went with the
        # cards, and it was the ONLY place this module read the discovery
        # artifact (`get_launch_stats_enveloped` -> `meta.work_total`). The
        # render sweep documented that read as "the only thing standing
        # between the artifact and this surface", guarded by
        # `isinstance(total, int) and total > 0`. The homepage now reads NO
        # artifact value at all, which is a STRONGER position than a guarded
        # one -- and the sweep's tests were rewritten to assert that absence
        # rather than left asserting a card that no longer exists.
        #
        # `_DISCOVERY_BLURB_PLAIN` above is still live: the carousel slide uses
        # it. The COUNTED variant and the deferred fill are gone with the card.
        # === Corpus Stats Band — advertises the scale of the corpus ===
        # Five HARDCODED headline numbers (web/stats_service.CORPUS_STATS). Rendered
        # synchronously — no async/placeholder/readiness poll, so no layout shift.
        from web.stats_service import get_corpus_stats as _get_corpus_stats
        _stats = _get_corpus_stats()
        _stat_specs = [
            ('collections_bookmark', 'manuscripts', tr('Manuscripts')),
            ('inventory_2', 'catalog_entries', tr('Catalog entries')),
            ('photo_library', 'images', tr('Images')),
            ('menu_book', 'scholarly_transcriptions', tr('Scholarly transcriptions')),
            ('subject', 'automatic_transcriptions', tr('Automatic transcriptions')),
        ]
        with ui.row().classes('w-full justify-center gap-2 flex-wrap mt-1 px-2'):
            for _icon_name, _key, _label in _stat_specs:
                with ui.column().classes('items-center justify-center px-3 py-2').style(
                    'min-width: 140px; min-height: 78px; flex: 1 1 140px; max-width: 220px; '
                    'border: 1px solid var(--border-light); border-radius: 10px; '
                    'background: var(--bg-tertiary);'
                ):
                    ui.icon(_icon_name).classes('text-2xl').style('color: var(--primary-600);')
                    ui.label(f"{_stats.get(_key, 0):,}").classes('text-xl font-bold').style(
                        'color: var(--text-primary);'
                    )
                    ui.label(_label).classes('text-xs text-center').style('color: var(--text-muted);')

        # === Info Carousel (auto-rotates + manual arrows) ===
        _card_style = 'background: var(--bg-tertiary); border: 1px solid var(--border-light);'
        _card_classes = 'w-full p-0 overflow-hidden cursor-pointer hover:shadow-xl transition-all'

        # Define carousel slides: (icon_or_img, heading, body, link)
        _slides_data = [
            {
                'icon': None,
                'img': 'https://upload.wikimedia.org/wikipedia/commons/f/f7/Education_%28T-S_K5.13%29_%28cropped%29.jpg',
                'heading': tr('What is the Cairo Genizah?'),
                'body': tr('Over 350,000 medieval manuscript fragments from a Cairo synagogue attic, now searchable for the first time'),
                'link': '/about',
            },
            {
                'icon': 'explore',
                'heading': tr('What can I do here?'),
                'body': tr('Search MiDRASH transcriptions of ~255,000 Genizah manuscripts with variants, find textual parallels, locate joins, browse images alongside text, and share discoveries with the research community.'),
                'link': '/help',
            },
            {
                'icon': 'dataset',
                'heading': tr('Data Sources'),
                'body': tr('Transcriptions: MiDRASH. Manuscript images: NLI, Cambridge, Oxford, and others. Scholarly descriptions, bibliography, and catalog data: NLI, FGP, PGP, Oxford, Cambridge, and others.'),
                'link': '/about',
            },
            {
                'icon': 'computer',
                'heading': tr('Desktop App'),
                'body': tr('A downloadable Windows application for power users: fast local search, offline access, and advanced workflows.'),
                'link': '/download',
            },
            {
                'icon': 'lightbulb',
                'heading': tr('Community Discoveries'),
                'body': tr('Researchers are already finding new joins and parallels. Share your own discoveries, suggest corrections, and contribute to the research community.'),
                'link': '/discoveries',
            },
        ]
        if _discovery_ready:
            _slides_data.append({
                'icon': 'travel_explore',
                'heading': tr('Computed Identifications'),
                'body': tr(_DISCOVERY_BLURB_PLAIN),
                'link': '/computed-identifications',
                'mark': 'home-carousel-computed',
            })
        if _atlas_ready:
            _slides_data.append({
                'icon': 'public',
                'heading': tr('The Visual Genizah Atlas'),
                'body': tr('A new interactive map of textual connections across the Cairo Genizah.'),
                'link': '/atlas',
                'mark': 'home-carousel-atlas',
            })

        # Build slide cards
        _slide_cards = []
        for i, slide in enumerate(_slides_data):
            card = ui.card().classes(_card_classes).props('role=button tabindex=0').style(_card_style)
            card.on('click', js_handler=go_to_js(slide['link']))
            if slide.get('mark'):
                card.mark(slide['mark'])
            if i > 0:
                card.set_visibility(False)
            with card:
                with ui.row().classes('w-full items-center gap-4 p-4 flex-wrap'):
                    if slide.get('img'):
                        import html as _html
                        _alt = _html.escape(slide.get('heading', ''))
                        ui.html(
                            f'<img src="{slide["img"]}" alt="{_alt}" loading="lazy"'
                            ' style="width: 100px; height: 80px; object-fit: cover; border-radius: 8px; opacity: 0.9;">',
                            sanitize=False
                        )
                    elif slide.get('icon'):
                        ui.icon(slide['icon']).classes('text-5xl').style('color: var(--primary-600); opacity: 0.8;')
                    with ui.column().classes('flex-1 gap-1'):
                        h2(slide['heading'], classes='text-lg font-bold', style='color: var(--text-primary);')
                        ui.label(slide['body']).classes('text-sm').style('color: var(--text-secondary);')
            _slide_cards.append(card)

        # Carousel state + controls
        _carousel = {'index': 0}

        def _show_slide(idx):
            _carousel['index'] = idx % len(_slide_cards)
            for j, c in enumerate(_slide_cards):
                c.set_visibility(j == _carousel['index'])
            _dot_update()

        def _next_slide():
            _show_slide(_carousel['index'] + 1)

        def _prev_slide():
            _show_slide(_carousel['index'] - 1)

        # Navigation row: prev arrow, dots, next arrow
        _prev_icon = 'chevron_right' if is_rtl() else 'chevron_left'
        _next_icon = 'chevron_left' if is_rtl() else 'chevron_right'
        with ui.row().classes('w-full justify-center items-center gap-1 mt-1'):
            ui.button(icon=_prev_icon, on_click=_prev_slide).props('flat dense round size=sm')
            _dots = []
            for i in range(len(_slide_cards)):
                dot = ui.icon('circle').classes('text-xs cursor-pointer').style(
                    f'color: {"var(--primary-600)" if i == 0 else "var(--border-light)"}; font-size: 8px;'
                )
                dot.on('click', lambda idx=i: _show_slide(idx))
                _dots.append(dot)
            ui.button(icon=_next_icon, on_click=_next_slide).props('flat dense round size=sm')

        def _dot_update():
            for j, dot in enumerate(_dots):
                dot.style(f'color: {"var(--primary-600)" if j == _carousel["index"] else "var(--border-light)"}; font-size: 8px;')

        # Auto-rotate every 15 seconds. asyncio task instead of ui.timer so the
        # callback does not raise 'parent_slot has been deleted' RuntimeError
        # when the user navigates away from /home before the interval fires.
        async def _auto_rotate():
            while True:
                await asyncio.sleep(15.0)
                if getattr(page_client, '_deleted', False):
                    return
                try:
                    _next_slide()
                except Exception:
                    return  # Carousel slots gone; stop rotating cleanly
        asyncio.ensure_future(_auto_rotate())

        # About + FAQ sections moved to the bottom of the page (below
        # Credits) and lang-gated. See _render_about_and_faq() at the
        # bottom of create_page().

        # === Seasonal banner (Pesach/other themes), hidden until next seasonal activation ===
        # The Pesach banner code is preserved in git history and the supporting module
        # web/pesach.py remains as a reusable template for future seasonal themes
        # (e.g. Rosh Hashanah, Hanukkah, Shavuot). To re-enable: uncomment below and
        # update the is_*_season() gate + fragment source.
        #
        # from web.pesach import is_pesach_season, get_random_pesach_fragments, EMOJI_WINE
        # if is_pesach_season():
        #     ... (see git history before commit hiding Pesach banner)

        # === Main Action Cards Grid ===
        # Changed to H2
        h2(tr('Research Tools'), classes='text-xl font-bold mt-3', style='color: var(--text-primary);')

        with ui.element('div').classes('w-full').style(
            'display: grid; grid-template-columns: repeat(auto-fill, minmax(280px, 1fr)); gap: 1rem;'
        ):

            # Search Card
            with ui.card().classes('p-0 overflow-hidden cursor-pointer hover:shadow-xl transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/search')).on('keydown.enter', js_handler=go_to_js('/search')).on('keydown.space', js_handler=go_to_js('/search')):
                with ui.column().classes('w-full'):
                    with ui.row().classes('w-full p-3 items-center gap-3').style(
                        'background: linear-gradient(135deg, var(--primary-600), var(--primary-700));'
                    ):
                        ui.icon('search').classes('text-3xl text-white')
                        with ui.column().classes('gap-0'):
                            h3(tr('Text Search'), classes='text-base font-bold text-white')
                            ui.label(tr('Search in manuscripts')).classes('text-xs text-white/80')

                    with ui.column().classes('p-3 gap-2'):
                        ui.label(tr('Search for words and phrases in the Genizah corpus')).classes('text-sm').style(
                            'color: var(--text-secondary);'
                        )
                        with ui.row().classes('gap-2 flex-wrap'):
                            for mode in ['Exact', 'Variants', 'Regex']:
                                ui.badge(tr(mode)).props('outline').classes('text-xs')

            # Parallels Card
            with ui.card().classes('p-0 overflow-hidden cursor-pointer hover:shadow-xl transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/parallels')).on('keydown.enter', js_handler=go_to_js('/parallels')).on('keydown.space', js_handler=go_to_js('/parallels')):
                with ui.column().classes('w-full'):
                    with ui.row().classes('w-full p-3 items-center gap-3').style(
                        'background: linear-gradient(135deg, #3b82f6, #1d4ed8);'
                    ):
                        ui.icon('compare_arrows').classes('text-3xl text-white')
                        with ui.column().classes('gap-0'):
                            h3(tr('Parallels Search'), classes='text-base font-bold text-white')

                    with ui.column().classes('p-3 gap-2'):
                        ui.label(tr('Enter a long text and find parallel texts in the Genizah')).classes('text-sm').style(
                            'color: var(--text-secondary);'
                        )
                        with ui.row().classes('gap-2 flex-wrap'):
                            ui.badge(tr('Lab Mode')).props('outline color=blue-9').classes('text-xs')
                            ui.badge(tr('Chunk Analysis')).props('outline color=blue-9').classes('text-xs')

            # Joins Lab Card
            with ui.card().classes('p-0 overflow-hidden cursor-pointer hover:shadow-xl transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/joins-lab')).on(
                'keydown.enter', js_handler=go_to_js('/joins-lab')
            ).on('keydown.space', js_handler=go_to_js('/joins-lab')).mark('joins-lab-tool-card'):
                with ui.column().classes('w-full'):
                    with ui.row().classes('w-full p-3 items-center gap-3').style(
                        'background: linear-gradient(135deg, #0f766e, #115e59);'
                    ):
                        ui.icon('join_inner').classes('text-3xl text-white')
                        with ui.column().classes('gap-0'):
                            h3(tr('Joins Lab'), classes='text-base font-bold text-white')
                            ui.label(tr('Find and compare joining fragments')).classes('text-xs text-white/80')

                    with ui.column().classes('p-3 gap-2'):
                        ui.label(tr(
                            'Pin an anchor fragment, build a line-by-line query, and compare possible physical joins.'
                        )).classes('text-sm').style('color: var(--text-secondary);')
                        with ui.row().classes('gap-2 flex-wrap'):
                            ui.badge(tr('Anchor')).props('outline color=teal-9').classes('text-xs')
                            ui.badge(tr('Candidates')).props('outline color=teal-9').classes('text-xs')

            # Browse by Shelfmark Card
            with ui.card().classes('p-0 overflow-hidden cursor-pointer hover:shadow-xl transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/browse')).on('keydown.enter', js_handler=go_to_js('/browse')).on('keydown.space', js_handler=go_to_js('/browse')):
                with ui.column().classes('w-full'):
                    with ui.row().classes('w-full p-3 items-center gap-3').style(
                        'background: linear-gradient(135deg, #f59e0b, #d97706);'
                    ):
                        ui.icon('menu_book').classes('text-3xl text-white')
                        with ui.column().classes('gap-0'):
                            h3(tr('Browse by Shelfmark'), classes='text-base font-bold text-white')
                            ui.label(tr('Navigate through manuscript pages')).classes('text-xs text-white/80')

                    with ui.column().classes('p-3 gap-2'):
                        ui.label(tr('Navigate through manuscript pages')).classes('text-sm').style(
                            'color: var(--text-secondary);'
                        )
                        with ui.row().classes('gap-2 flex-wrap'):
                            ui.badge(tr('Transcriptions')).props('outline color=deep-orange-10').classes('text-xs')
                            ui.badge(tr('Images')).props('outline color=deep-orange-10').classes('text-xs')

            # Browse by Identification Card
            with ui.card().classes('p-0 overflow-hidden cursor-pointer hover:shadow-xl transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/catalog-browse')).on('keydown.enter', js_handler=go_to_js('/catalog-browse')).on('keydown.space', js_handler=go_to_js('/catalog-browse')):
                with ui.column().classes('w-full'):
                    with ui.row().classes('w-full p-3 items-center gap-3').style(
                        'background: linear-gradient(135deg, #8b5cf6, #6d28d9);'
                    ):
                        ui.icon('category').classes('text-3xl text-white')
                        with ui.column().classes('gap-0'):
                            h3(tr('Browse by Identification'), classes='text-base font-bold text-white')
                            ui.label(tr('Domains, authors & works')).classes('text-xs text-white/80')

                    with ui.column().classes('p-3 gap-2'):
                        ui.label(tr('Browse the manuscript corpus by scholarly domain classifications, author attributions, and work identifications.')).classes('text-sm').style(
                            'color: var(--text-secondary);'
                        )
                        with ui.row().classes('gap-2 flex-wrap'):
                            ui.badge(tr('Domains')).props('outline color=purple').classes('text-xs')
                            ui.badge(tr('Authors')).props('outline color=purple').classes('text-xs')

            # Computed Identifications Card. It uses the same flag+asset gate as
            # the page route and keeps the established suggestion-not-verdict
            # wording from the launch announcement.
            if _discovery_ready:
                with ui.card().classes('p-0 overflow-hidden cursor-pointer hover:shadow-xl transition-all').props(
                    'role=button tabindex=0'
                ).on('click', js_handler=go_to_js('/computed-identifications')).on(
                    'keydown.enter', js_handler=go_to_js('/computed-identifications')
                ).on(
                    'keydown.space', js_handler=go_to_js('/computed-identifications')
                ).mark('computed-tool-card'):
                    with ui.column().classes('w-full'):
                        with ui.row().classes('w-full p-3 items-center gap-3').style(
                            'background: linear-gradient(135deg, #6366f1, #4338ca);'
                        ):
                            ui.icon('travel_explore').classes('text-3xl text-white')
                            with ui.column().classes('gap-0'):
                                h3(tr('Computed Identifications'), classes='text-base font-bold text-white')
                                ui.label(tr('Review algorithmic text matches')).classes('text-xs text-white/80')

                        with ui.column().classes('p-3 gap-2'):
                            ui.label(tr(_DISCOVERY_BLURB_PLAIN)).classes('text-sm').style(
                                'color: var(--text-secondary);'
                            )
                            with ui.row().classes('gap-2 flex-wrap'):
                                ui.badge(tr('Text matching')).props('outline color=indigo-9').classes('text-xs')
                                ui.badge(tr('Requires review')).props('outline color=indigo-9').classes('text-xs')

            # Community Card
            with ui.card().classes('p-0 overflow-hidden cursor-pointer hover:shadow-xl transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/discoveries')).on('keydown.enter', js_handler=go_to_js('/discoveries')).on('keydown.space', js_handler=go_to_js('/discoveries')):
                with ui.column().classes('w-full'):
                    with ui.row().classes('w-full p-3 items-center gap-3').style(
                        'background: linear-gradient(135deg, #ec4899, #be185d);'
                    ):
                        ui.icon('lightbulb').classes('text-3xl text-white')
                        with ui.column().classes('gap-0'):
                            h3(tr('Community'), classes='text-base font-bold text-white')
                            ui.label(tr('Community discoveries, questions, and contributions')).classes('text-xs text-white/80')

                    with ui.column().classes('p-3 gap-2'):
                        ui.label(tr('View community discoveries, questions, and share your own findings')).classes('text-sm').style(
                            'color: var(--text-secondary);'
                        )
                        with ui.row().classes('gap-2 flex-wrap'):
                            ui.badge(tr('Discoveries')).props('outline color=pink-9').classes('text-xs')
                            ui.badge(tr('Corrections')).props('outline color=pink-9').classes('text-xs')

            # Connections Atlas Teaser Card (beta, claim-free)
            # Gated on the SAME atlas_preview_available() predicate as the /atlas
            # page route, its nav link, and the data routes — a
            # flag-ON/asset-missing window must never advertise a broken link
            # from a fourth surface (the homepage). Static card (no async data
            # fetch) — CLS-safe — and carries no claim-level statements (no
            # counts, no "identifications", no "discoveries found").
            if _atlas_ready:
                with ui.card().classes('p-0 overflow-hidden cursor-pointer hover:shadow-xl transition-all').props(
                    'role=button tabindex=0'
                ).on('click', js_handler=go_to_js('/atlas')).on('keydown.enter', js_handler=go_to_js('/atlas')).on('keydown.space', js_handler=go_to_js('/atlas')).mark('atlas-teaser-card'):
                    with ui.column().classes('w-full'):
                        with ui.row().classes('w-full p-3 items-center gap-3').style(
                            'background: linear-gradient(135deg, #14b8a6, #0f766e);'
                        ):
                            ui.icon('hub').classes('text-3xl text-white')
                            with ui.column().classes('gap-0'):
                                h3(tr('The Genizah Atlas'), classes='text-base font-bold text-white')
                                ui.label(tr('Explore the Genizah Atlas')).classes('text-xs text-white/80')

                        with ui.column().classes('p-3 gap-2'):
                            ui.label(
                                tr('A preview map of textual connections across the Cairo Genizah — '
                                   'a claim-free, algorithmically laid-out overview.')
                            ).classes('text-sm').style('color: var(--text-secondary);')
                            with ui.row().classes('gap-2 flex-wrap'):
                                ui.badge(tr('Beta')).props('outline color=teal-9').classes('text-xs')

        # === Secondary Actions Row ===
        with ui.row().classes('w-full gap-3 mt-3 flex-wrap'):

            # Personal Lists
            with ui.card().classes('flex-1 min-w-64 p-4 cursor-pointer hover:shadow-lg transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/lists')).on('keydown.enter', js_handler=go_to_js('/lists')).on('keydown.space', js_handler=go_to_js('/lists')):
                with ui.row().classes('items-center gap-4'):
                    with ui.element('div').classes('p-3 rounded-xl').style('background: var(--primary-100);'):
                        ui.icon('star').classes('text-2xl').style('color: var(--primary-700);')
                    with ui.column().classes('gap-1'):
                        # Changed to H3
                        h3(tr('Personal Lists'), classes='text-lg font-bold', style='color: var(--text-primary);')
                        ui.label(tr('Organize and save manuscripts for easy access')).classes('text-sm').style(
                            'color: var(--text-muted);'
                        )

            # Lab Settings
            with ui.card().classes('flex-1 min-w-64 p-4 cursor-pointer hover:shadow-lg transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/settings')).on('keydown.enter', js_handler=go_to_js('/settings')).on('keydown.space', js_handler=go_to_js('/settings')):
                with ui.row().classes('items-center gap-4'):
                    with ui.element('div').classes('p-3 rounded-xl').style('background: #dbeafe;'):
                        ui.icon('tune').classes('text-2xl text-blue-700')
                    with ui.column().classes('gap-1'):
                        # Changed to H3
                        h3(tr('Lab Settings'), classes='text-lg font-bold', style='color: var(--text-primary);')
                        ui.label(tr('Configure advanced search parameters')).classes('text-sm').style(
                            'color: var(--text-muted);'
                        )

            # Help Center
            with ui.card().classes('flex-1 min-w-64 p-4 cursor-pointer hover:shadow-lg transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/help')).on('keydown.enter', js_handler=go_to_js('/help')).on('keydown.space', js_handler=go_to_js('/help')):
                with ui.row().classes('items-center gap-4'):
                    with ui.element('div').classes('p-3 rounded-xl').style('background: #fef3c7;'):
                        ui.icon('help_center').classes('text-2xl text-amber-700')
                    with ui.column().classes('gap-1'):
                        # Changed to H3
                        h3(tr('Help Center'), classes='text-lg font-bold', style='color: var(--text-primary);')
                        ui.label(tr('Learn how to use the Genizah site')).classes('text-sm').style(
                            'color: var(--text-muted);'
                        )

            # Desktop App
            with ui.card().classes('flex-1 min-w-64 p-4 cursor-pointer hover:shadow-lg transition-all').props(
                'role=button tabindex=0'
            ).on('click', js_handler=go_to_js('/download')).on('keydown.enter', js_handler=go_to_js('/download')).on('keydown.space', js_handler=go_to_js('/download')):
                with ui.row().classes('items-center gap-4'):
                    with ui.element('div').classes('p-3 rounded-xl').style('background: #e0e7ff;'):
                        ui.icon('download').classes('text-2xl text-indigo-700')
                    with ui.column().classes('gap-1'):
                        h3(tr('Desktop App'), classes='text-lg font-bold', style='color: var(--text-primary);')
                        ui.label(tr('Fast, powerful, works offline')).classes('text-sm').style(
                            'color: var(--text-muted);'
                        )

        # === Recent Activity Section ===
        with ui.card().classes('w-full p-4 mt-3'):
            with ui.row().classes('w-full items-center justify-between mb-3'):
                # Changed to H2
                h2(tr('Recent Activity'), classes='text-lg font-bold', style='color: var(--text-primary);')
                ui.button(tr('View All'), icon='arrow_back' if is_rtl() else 'arrow_forward').props('flat dense').on(
                    'click', js_handler=go_to_js('/lists')
                )

            # Recent items container (min-height reserves space so the async
            # 0.3s load doesn't shift the System Status section below it — CLS).
            recent_container = ui.row().classes('w-full gap-3 flex-wrap').style('min-height: 104px;')

            def render_recent(recent_items):
                recent_container.clear()
                with recent_container:
                    if state.lists_mgr:
                        if recent_items:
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
                        else:
                            with ui.column().classes('w-full items-center py-8'):
                                ui.icon('history').classes('text-4xl').style('color: var(--text-muted);')
                                ui.label(tr('No recent activity')).classes('text-sm').style(
                                    'color: var(--text-muted);'
                                )
                    else:
                        with ui.column().classes('w-full items-center py-8'):
                            ui.spinner(size='lg')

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
                    show_load_error(recent_container)
            asyncio.ensure_future(_deferred_load_recent())

        # === System Status Section ===
        with ui.expansion(tr('System Status'), icon='info').classes('w-full mt-3'):
            with ui.row().classes('w-full gap-4 p-3 flex-wrap'):
                def status_item(label, value_fn, icon_name):
                    with ui.column().classes('min-w-40'):
                        with ui.row().classes('items-center gap-2'):
                            ui.icon(icon_name).classes('text-lg').style('color: var(--primary-600);')
                            ui.label(label).classes('font-medium').style('color: var(--text-secondary);')
                        val = ui.label('...').classes('text-xl font-bold').style('color: var(--text-primary);')

                        def refresh():
                            if state.is_ready():
                                val.text = str(value_fn())

                        async def _deferred_status_refresh():
                            await asyncio.sleep(0.5)
                            try:
                                refresh()
                            except Exception:
                                pass  # Deferred status refresh failed; page still usable
                        asyncio.ensure_future(_deferred_status_refresh())

                status_item(
                    tr('Indexed Pages'),
                    lambda: f"{state.searcher.searcher.num_docs:,}" if state.searcher and state.searcher.searcher else "0",
                    'library_books'
                )
                status_item(
                    tr('Cached Metadata'),
                    lambda: len(state.meta_mgr.nli_cache) if state.meta_mgr else 0,
                    'storage'
                )
                status_item(
                    tr('Personal Lists'),
                    lambda: len(state.lists_mgr.get_all_lists())
                    if state.lists_mgr and GlobalAuthState.is_logged_in() else 0,
                    'star'
                )
                status_item(
                    tr('Lab Index'),
                    lambda: tr("Ready") if state.lab_engine and not state.lab_engine.lab_index_needs_rebuild else tr("Rebuild Needed"),
                    'science'
                )

        # === Credits Section ===
        with ui.card().classes('w-full p-4 mt-3').style('background: var(--bg-tertiary);'):
            with ui.row().classes('w-full items-start gap-4'):
                ui.icon('info').classes('text-2xl').style('color: var(--primary-600);')
                with ui.column().classes('flex-1 gap-2'):
                    # Changed to H3
                    h3(tr('Data Sources'), classes='text-lg font-bold', style='color: var(--text-primary);')
                    ui.label(tr('Transcriptions provided by the MiDRASH Project')).classes('text-sm').style('color: var(--text-secondary);')

                    # Citation
                    with ui.column().classes('gap-1 mt-2'):
                        ui.label(tr('Citation:')).classes('text-xs font-semibold').style('color: var(--text-muted);')
                        ui.label('Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., Shmidman, A., Lavee, M., Siew, T., Raziel Kretzmer, V., Vasyutinsky Shapira, D., Olszowy-Schlanger, J., & Gila, Y. (2025). MiDRASH Automatic Transcriptions of the Cairo Geniza Fragments [Data set]. Zenodo.').classes('text-xs').style('color: var(--text-muted); direction: ltr; text-align: left;')

                    # Zenodo link
                    with ui.row().classes('items-center gap-2 mt-1').style('direction: ltr;'):
                        ui.icon('open_in_new').classes('text-sm').style('color: var(--primary-600);')
                        ui.link('https://doi.org/10.5281/zenodo.17734473', 'https://doi.org/10.5281/zenodo.17734473', new_tab=True).classes('text-sm').style('color: var(--primary-600); text-decoration: none;')

                    # License
                    ui.label(tr('Licensed under CC BY 4.0')).classes('text-xs mt-2').style('color: var(--text-muted);')

                    # The other sources, as README.md's "Credits & Data" lists them.
                    ui.label(tr('Catalogue data, images and texts')).classes('text-sm mt-3').style('color: var(--text-secondary);')
                    with ui.column().classes('gap-1'):
                        for _names, _detail in data_sources(_discovery_ready):
                            ui.html(_data_source_html(_names, _detail), sanitize=False).classes('text-xs').style(
                                'color: var(--text-muted); line-height: 1.6;')

        # === SEO content + FAQ, at the bottom of the page ===
        # One block per UI language (no longer rendering both side-by-side).
        # The matching FAQPage JSON-LD in web/main.py:dashboard_page() is
        # also lang-gated so the Q&A text on the page matches the
        # structured-data payload byte-for-byte (Google rich-result rule).
        _is_he = is_rtl()
        with ui.element('section').classes('w-full mt-3 px-5 py-3').style(
            'background: var(--bg-tertiary); border: 1px solid var(--border-light); border-radius: 8px;'
        ):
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

        with ui.element('section').classes('w-full mt-3 px-5 py-3').style(
            'background: var(--bg-tertiary); border: 1px solid var(--border-light); border-radius: 8px;'
        ):
            if _is_he:
                ui.html(
                    '''
<h2 lang="he" dir="rtl" style="color: var(--text-primary); font-size: 1.1rem; font-weight: 700; margin: 0 0 0.75rem 0; text-align: right;">שאלות נפוצות</h2>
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
<h2 lang="en" style="color: var(--text-primary); font-size: 1.1rem; font-weight: 700; margin: 0 0 0.75rem 0;">Frequently Asked Questions</h2>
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
