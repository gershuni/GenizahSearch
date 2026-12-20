"""Shared-shell and crawler visibility checks for the guided /start page."""

from pathlib import Path

from fastapi import FastAPI
from fastapi.testclient import TestClient

from web.api import init_api_routes


def test_start_route_and_navigation_are_registered():
    source = Path('web/main.py').read_text(encoding='utf-8')

    assert "@ui.page('/start'" in source
    assert "safe_user_set('current_page', '/start')" in source
    assert "page_meta(\n        '/start'" in source
    assert "from web.pages.start import create_start_page" in source

    home_item = "('/', 'o_home', tr('Home'), None)"
    start_item = "('/start', 'o_explore', tr('Start Here'), None)"
    about_item = "('/about', 'o_info', tr('About the Genizah'), None)"
    assert source.index(home_item) < source.index(start_item) < source.index(about_item)


def test_start_is_a_primary_llms_entry_and_static_sitemap_page():
    bare = FastAPI()
    init_api_routes(app_override=bare)
    client = TestClient(bare)

    llms = client.get('/llms.txt')
    assert llms.status_code == 200
    assert '[Start here](https://genizahsearch.com/start)' in llms.text

    sitemap = client.get('/sitemap-static.xml')
    assert sitemap.status_code == 200
    assert '<loc>https://genizahsearch.com/start</loc>' in sitemap.text


def test_homepage_has_native_start_link_and_bounded_event_properties():
    source = Path('web/pages/home.py').read_text(encoding='utf-8')

    assert "ui.link(target='/start')" in source
    assert "'welcome_action_clicked'" in source
    assert "'route_id': 'home'" in source
    assert "'action_id': 'home_start_here'" in source
    assert "'difficulty': 'introductory'" in source
    # The label is a question and where its answer is: the heading of the first of the page's two
    # boxes, and the box's main link (bold, not a filled button: the Search button is the page's
    # one filled action).
    assert "h2(tr(\"What's on this website?\"), classes='gs-home-door-title')" in source
    assert "ui.label(_onward(tr('Start here to explore the Cairo Genizah')))" in source
    start_link = source[source.index("ui.link(target='/start')"):]
    assert "'gs-home-door-link gs-home-door-go'" in start_link[:120]
    assert 'a.gs-home-door-link.gs-home-door-go { font-weight: 700; }' in source
    assert 'Not sure what to search? Start here' not in source
    assert "'query'" not in source[source.index("'welcome_action_clicked'"):source.index("'welcome_action_clicked'") + 500]
    assert "'shelfmark'" not in source[source.index("'welcome_action_clicked'"):source.index("'welcome_action_clicked'") + 500]


def test_the_home_title_is_centred_in_hebrew_as_in_english():
    """The hero is one centred column, and its title is an ``h1``.

    ``common.css`` puts every Hebrew heading at the right with ``!important``
    (``.hebrew-mode h1``, one class and one element). The home page's own rule has to outrank
    that, which takes two classes and ``!important``; without it the Hebrew title sat to the
    right of the line under it (65 px on a wide screen, and ragged on a phone, where it wraps).
    """
    from web.pages.home import HOME_STYLES

    common = Path('web/static/common.css').read_text(encoding='utf-8')
    block = common.split('.hebrew-mode h1,', 1)[1].split('}', 1)[0]
    assert 'text-align: right !important' in block, (
        'common.css no longer right-aligns Hebrew headings this way: re-check that the home '
        "title's own rule is still needed and still wins"
    )
    assert '.gs-home-hero .gs-home-title { text-align: center !important; }' in HOME_STYLES


def test_the_home_page_opens_on_the_start_pages_ground():
    """The home page's search block has the ground of the Start page's top block: the same two
    gradients (a soft light from the corner over the theme's two surfaces), rounding and shadow,
    so the two pages open alike. Theme variables only: the three themes follow with no rule of
    their own, and the block draws no image (a manuscript behind the text was weighed and left
    out: Hebrew type over Hebrew script)."""
    import re

    from web.pages.home import HOME_STYLES

    def rule(css: str, selector: str) -> str:
        body = css.split(selector + ' {', 1)[1].split('}', 1)[0]
        return ' '.join(re.sub(r'/\*.*?\*/', ' ', body, flags=re.S).split())

    def declaration(body: str, name: str) -> str:
        return re.search(rf'(?:^|; ){name}: ([^;]+);', body).group(1)

    home = rule(HOME_STYLES, '.gs-home-hero')
    start = rule(Path('web/pages/start.py').read_text(encoding='utf-8'), '.start-hero')
    for name in ('background', 'border-radius', 'box-shadow', 'border'):
        assert declaration(home, name) == declaration(start, name), name
    assert 'radial-gradient(' in declaration(home, 'background')
    assert 'url(' not in home and not re.search(r'#[0-9a-fA-F]{3,8}\b', home), home


def test_start_primary_action_keeps_theme_safe_text_and_about_is_reciprocal():
    start_source = Path('web/pages/start.py').read_text(encoding='utf-8')
    about_source = Path('web/pages/about.py').read_text(encoding='utf-8')

    assert '.start-page a.start-action-primary' in start_source
    assert 'color: var(--text-inverse) !important' in start_source
    assert 'ui.link(target="/about")' in start_source
    assert "ui.link(target='/start')" in about_source


def test_computed_examples_use_an_intentional_responsive_four_card_grid():
    source = Path('web/pages/start.py').read_text(encoding='utf-8')

    assert '.start-computed-grid { grid-template-columns: repeat(4, minmax(0, 1fr)); }' in source
    assert '@media (max-width: 1100px)' in source
    assert 'container_class="start-computed-grid"' in source
    assert 'image_src=str(entry["thumbnail"])' in source


def test_about_links_to_help_anchors_that_exist():
    """About linked /help#api twice; Help's anchor is help-api (its own contents use it). The
    page's tools are one list for both languages now (about_tool_groups), which links it once."""
    import re
    about_source = Path('web/pages/about.py').read_text(encoding='utf-8')
    help_source = Path('web/pages/help.py').read_text(encoding='utf-8')
    anchors = set(re.findall(r'name="([\w-]+)"', help_source)) | set(re.findall(r"name='([\w-]+)'", help_source))
    linked = re.findall(r'/help#([\w-]+)', about_source)
    assert linked.count('help-api') == 1
    assert set(linked) <= anchors, set(linked) - anchors
