# -*- coding: utf-8 -*-
"""All pages, image side (web/pages/browse_all_pages.py): each page's image is the one the single
page would show for it, with its own credit, a fallback and a full image on zoom; the panes
follow each other page by page; the print sheet is the text alone, as before."""
from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from web.pages import browse_all_pages as bap
from web.services import BrowsePage, DocumentPage

BROWSE = Path(__file__).resolve().parents[1] / 'web' / 'pages' / 'browse.py'
NLI_SYS = '990000862190205171'


def _current(**fields) -> BrowsePage:
    base = dict(uid='u0', p_num=1, text='', full_header='', total_pages=3, current_idx=0,
                sys_id=NLI_SYS, shelfmark='Ms. EVR ARAB II 11', library_code='RNL',
                attribution='הספרייה הלאומית')
    base.update(fields)
    return BrowsePage(**base)


def _pages(count: int, sys_id: str = NLI_SYS, headers=None) -> list:
    headers = headers or [''] * count
    return [DocumentPage(uid=f'u{i}', p_num=i + 1, text=f'text {i}', full_header=headers[i], sys_id=sys_id)
            for i in range(count)]


@pytest.fixture(autouse=True)
def _nli_answers(monkeypatch):
    from shared import nli_circuit_breaker
    monkeypatch.setattr(nli_circuit_breaker, 'is_open', lambda: False)


def test_each_page_of_an_nli_manuscript_has_its_own_image_smaller_first():
    images = bap.page_images(_pages(3), _current(), lang='he')
    assert [i['p_num'] for i in images] == [1, 2, 3]
    assert len({i['viewer_id'] for i in images}) == 3, 'each image its own viewer id'
    for n, image in enumerate(images):
        assert image['has_image']
        assert image['full'].startswith(f'/api/nli_image_by_sysid/{NLI_SYS}?page={n}')
        assert 'width=' not in image['full'], 'the full image is the one zoom brings'
        assert image['src'] == f"{image['full']}&width={bap.PANE_WIDTH}"
        assert image['fallback_page_idx'] == n
        assert not image['oxford'] and not image['credit_fallback']
        assert image['credit']['text'] == 'הספרייה הלאומית'
        assert image['credit']['link'].endswith(f'PNX_MANUSCRIPTS{NLI_SYS}')


def test_a_page_in_a_second_volume_asks_for_its_own_image_list():
    volumes = [{'ie_id': 'IE111', 'suffix': 1}, {'ie_id': 'IE222', 'suffix': 2}]
    pages = _pages(2, headers=['IE111_P001_FL1', 'IE222_P001_FL2'])
    images = bap.page_images(pages, _current(volumes=volumes), lang='en')
    assert '&suffix=' not in images[0]['full']
    assert '&suffix=2' in images[1]['full']
    assert images[1]['volume_suffix'] == 2


@pytest.fixture(scope='module')
def oxford_catalogue():
    """The real Oxford catalogue (oxford_full_db.json, as tests/test_bodleian_links.py reads it)."""
    from shared.codicological import CodicologicalManager
    codico = CodicologicalManager()
    assert codico.load()
    return codico


class _Catalogue:
    """The metadata manager's two Oxford lookups, for one shelfmark, over the real catalogue."""

    def __init__(self, codico, shelfmark):
        self.codico_mgr, self.shelfmark = codico, shelfmark

    def get_part_for_folio(self, _sys_id):
        return self.codico_mgr._resolve_part_by_folio_range(self.shelfmark)

    def get_part_metadata(self, part_id):
        return self.codico_mgr.get_part_metadata(part_id)


BODLEIAN = 'https://hebrew.bodleian.ox.ac.uk/fragments/full/'
# The NLI crossref of 990053436560205171: four pages over two leaves, 55(a) and 55(b)
# (tests/test_bodleian_links.py::test_more_than_two_pages_match_original_filenames).
E40_FOLIOS = [{'folio_label': position, 'image_source_name': 'MS_HEB_e_40_' + label}
              for position, label in zip(('1r', '1v', '2r', '2v'), ('55(a)a', '55(a)b', '55(b)a', '55(b)b'))]


def test_an_oxford_fragment_shows_the_bodleian_side_through_the_website(oxford_catalogue):
    exact = 'https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_e_93_58a.jpg'
    current = _current(sys_id='990001234560205171', shelfmark='MS heb. e.93/58', library_code='Oxford',
                       is_oxford=True, attribution='Image provided by the Bodleian Libraries',
                       bodleian_links={'current': exact}, total_pages=2)
    images = bap.page_images(_pages(2, sys_id=current.sys_id), current, lang='en',
                             catalogue=_Catalogue(oxford_catalogue, current.shelfmark))
    first, second = images
    assert first['full'].startswith('/api/bodleian_image/full/MS_HEB_e_93_58a.jpg')
    assert first['src'].startswith('/api/bodleian_image/thumbs/MS_HEB_e_93_58a.jpg'), \
        "the Bodleian's own thumbnail first: its files take no width"
    assert second['full'].startswith('/api/bodleian_image/full/MS_HEB_e_93_58b.jpg')
    assert first['oxford'] and first['oxford_direct'] == exact
    assert first['credit']['text'] == 'MS heb. e.93/58 · Image provided by the Bodleian Libraries'
    assert first['credit']['link'] == exact
    assert 'hebrew.bodleian.ox.ac.uk' not in first['src'] + first['full'], \
        "a reader's browser never asks the Bodleian itself (GS-255)"


def test_an_oxford_fragment_the_reader_shows_from_nli_keeps_its_bodleian_fallback(oxford_catalogue):
    """The reader chose NLI: an NLI image that fails is tried at the Bodleian, as on the single
    page, whose flag is the side's availability, not the source shown (Codex on PR 403)."""
    exact = 'https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_e_93_58a.jpg'
    current = _current(sys_id='990001234560205171', shelfmark='MS heb. e.93/58', library_code='Oxford',
                       is_oxford=True, attribution='Image provided by the Bodleian Libraries',
                       bodleian_links={'current': exact}, total_pages=2)
    images = bap.page_images(_pages(2, sys_id=current.sys_id), current, lang='en',
                             active_source='nli', source_user_override=True,
                             catalogue=_Catalogue(oxford_catalogue, current.shelfmark))
    first = images[0]
    assert first['full'].startswith(f'/api/nli_image_by_sysid/{current.sys_id}?page=0'), 'NLI, as chosen'
    assert first['oxford'] and first['oxford_direct'] == exact
    assert images[1]['oxford_direct'] == exact.replace('58a', '58b')
    tag = bap.image_html(first, current.sys_id)
    assert f'data-oxford-direct="{exact}"' in tag
    assert f"handleImageError(this, '{current.sys_id}', 0, true, '')" in tag
    assert first['credit']['link_oxford'] == exact, 'the credit can change back to the Bodleian'


def test_each_oxford_page_is_its_own_leaf_through_the_catalogue(oxford_catalogue):
    """Several leaves: each page's side is the catalogue's, matched through the library's file
    names, as the single page finds it. The third page is 55(b)a; from the shelfmark alone it was
    55a, the first leaf's."""
    current = _current(sys_id='990053436560205171', shelfmark='MS heb. e.40/55', library_code='Oxford',
                       is_oxford=True, total_pages=4, folio_images=E40_FOLIOS,
                       bodleian_links={'current': BODLEIAN + 'MS_HEB_e_40_55(a)a.jpg'})
    images = bap.page_images(_pages(4, sys_id=current.sys_id), current, lang='en',
                             catalogue=_Catalogue(oxford_catalogue, current.shelfmark))
    assert [i['oxford_direct'] for i in images] == [
        BODLEIAN + f'MS_HEB_e_40_55({leaf}){side}.jpg' for leaf in 'ab' for side in 'ab']
    assert images[2]['full'].startswith('/api/bodleian_image/full/MS_HEB_e_40_55(b)a.jpg')


def test_an_oxford_page_the_catalogue_cannot_place_shows_the_nli_image(oxford_catalogue):
    """Without the library's file names a third page has no known side: the NLI image, as on the
    single page, never a guess from the shelfmark."""
    current = _current(sys_id='990053436560205171', shelfmark='MS heb. e.40/55', library_code='Oxford',
                       is_oxford=True, total_pages=4,
                       bodleian_links={'current': BODLEIAN + 'MS_HEB_e_40_55(a)a.jpg'})
    images = bap.page_images(_pages(4, sys_id=current.sys_id), current, lang='en',
                             catalogue=_Catalogue(oxford_catalogue, current.shelfmark))
    assert images[0]['oxford']
    for image in images[1:]:
        assert not image['oxford'] and not image['oxford_direct']
        assert image['full'].startswith(f'/api/nli_image_by_sysid/{current.sys_id}?page={image["p_num"] - 1}')


def test_a_catalogue_only_record_has_no_image_and_keeps_its_text():
    synthetic = '990000012345000000'
    images = bap.page_images(_pages(1, sys_id=synthetic), _current(sys_id=synthetic), lang='en')
    assert images[0]['has_image'] is False
    assert images[0]['src'] == ''


def test_the_credit_follows_the_library_whose_image_is_shown():
    current = _current(cambridge_images=[{'url': 'x'}], external_provider='cambridge', is_cambridge=True,
                       attribution='Cambridge University Library', attribution_nli='NLI Ktiv')
    cudl = bap.page_credit(current, {'active_source': 'cambridge', 'has_image': True}, lang='en')
    assert cudl['text'] == 'Cambridge University Library'
    assert cudl['link'] == 'https://cudl.lib.cam.ac.uk/'
    # The Cambridge route stands NLI's image in for a page CUDL lacks: NLI's credit then.
    stand_in = bap.page_credit(current, {'active_source': 'cambridge', 'nli_stand_in': True}, lang='en')
    assert stand_in['text'] == 'NLI Ktiv'
    assert 'PNX_MANUSCRIPTS' in stand_in['link']
    nli = bap.page_credit(current, {'active_source': 'nli'}, lang='en')
    assert nli['text'] == 'NLI Ktiv'
    # Both forms travel with the label, for the browser's fallback to NLI's image.
    assert cudl['text_nli'] == 'NLI Ktiv'


def test_a_library_image_falls_back_to_nli_with_nli_credit():
    current = _current(cambridge_images=[{'url': 'x'}], external_provider='jts',
                       attribution='The Library of The Jewish Theological Seminary')
    images = bap.page_images(_pages(1), current, lang='en')
    assert images[0]['full'].startswith(f'/api/jts_image/{NLI_SYS}?page=0')
    assert images[0]['credit_fallback'] is True


def test_the_image_tag_loads_lazily_and_takes_the_single_pages_fallbacks():
    images = bap.page_images(_pages(2), _current(), lang='en')
    tag = bap.image_html(images[1], NLI_SYS)
    assert 'loading="lazy"' in tag
    assert 'class="rd-zoomable rd-page-image"' in tag, "the desk's viewer script drives it"
    assert f'id="{images[1]["viewer_id"]}"' in tag
    assert f'data-zoom-src="{images[1]["full"].replace("&", "&amp;")}"' in tag
    assert f"handleImageError(this, '{NLI_SYS}', 1, false, '')" in tag
    assert 'data-unavailable-label=' in tag
    assert 'data-outage-label=' in tag, "a library not answering is said, as on the single page"
    assert 'data-retry-label=' in tag


def test_an_odd_sys_id_cannot_leave_the_handlers_string():
    image = bap.page_images(_pages(1), _current(), lang='en')[0]
    tag = bap.image_html(image, "9'); alert(1); //")
    handler = re.search(r'onerror="([^"]*)"', tag).group(1)
    assert "9\\&#x27;); alert(1)" in handler


def test_the_panes_follow_each_other_by_page():
    js = bap.sync_js(7)
    assert js.startswith('window.rdSyncPanes && window.rdSyncPanes(7, 500, ')
    for part in ('rd-img-page-', 'rd-text-page-', '.rd-pages-image-pane', '.rd-pages-text-pane', '"band": 0.4'):
        assert part in js


def _all_pages_branch() -> str:
    lines = BROWSE.read_text(encoding='utf-8').splitlines()
    start = next(i for i, ln in enumerate(lines[:-1])
                 if 'if state.view_all:' in ln and 'Show all pages' in lines[i + 1])
    indent = len(lines[start]) - len(lines[start].lstrip())
    for j in range(start + 1, len(lines)):
        stripped = lines[j].strip()
        if stripped and len(lines[j]) - len(lines[j].lstrip()) <= indent and stripped.startswith(('elif ', 'else:')):
            return '\n'.join(lines[start:j])
    raise AssertionError('the all-pages branch has no end')


def test_the_all_pages_view_draws_the_images_beside_the_texts():
    block = _all_pages_branch()
    assert 'render_all_pages_images(' in block
    assert "classes('rd-pages-image-col print-hide')" in block, \
        'the printed sheet is the text alone, as before'
    assert "f'id=\"{TEXT_PAGE_PREFIX}{idx}\"'" in block or 'TEXT_PAGE_PREFIX' in block, \
        "each page's text carries the id the image pane scrolls to"
    assert 'all_pages_sync_js(' in block
    assert 'rdViewerDrawn' in block, "the desk's viewer script set up for these images"


class _Button:
    def __init__(self, icon=None, on_click=None):
        self.icon, self.on_click, self.attrs, self.js, self.tip = icon, on_click, '', None, None

    def props(self, attrs):
        self.attrs += attrs
        return self

    def on(self, event, js_handler=None):
        assert event == 'click'
        self.js = js_handler
        return self

    def tooltip(self, text):
        self.tip = text
        return self


class _Row:
    def classes(self, _):
        return self

    def props(self, _):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False


def _tools(monkeypatch, *, has_images):
    buttons = []

    def button(icon=None, on_click=None):
        buttons.append(_Button(icon, on_click))
        return buttons[-1]

    def element(tag):
        assert tag == 'span'
        buttons.append(_Button('rule'))
        return _Row()

    monkeypatch.setattr(bap, 'ui', type('ui', (), {'button': staticmethod(button), 'row': staticmethod(_Row),
                                                   'element': staticmethod(element)}))
    calls = []
    monkeypatch.setattr(bap, 'toggle_line_numbers', lambda: calls.append('line_numbers'))
    monkeypatch.setattr(bap, 'copy_pages', lambda pages, citation: calls.append(('copy', pages, citation)))
    pages, cite = _pages(2), (lambda: 'Cite as: X')
    bap.render_tools(pages, text_size=lambda: calls.append('text_size'),
                     on_parallels=lambda: calls.append('parallels'), has_images=has_images, citation=cite)
    order = [b.icon for b in buttons]
    tools = {re.search(r'data-testid="all-pages-([a-z-]+)"', b.attrs).group(1): b
             for b in buttons if b.icon != 'rule'}
    return tools, calls, (pages, cite), order


def test_the_view_has_the_single_pages_text_tools(monkeypatch):
    tools, calls, (pages, cite), order = _tools(monkeypatch, has_images=True)
    assert list(tools) == ['images', 'line-numbers', 'copy', 'print', 'parallels'], \
        'what changes the view, then what acts on the text, Parallels Search (it leaves) last'
    assert calls == ['text_size'], "the text's size buttons drawn among them"
    assert order.index('rule') == order.index('content_copy') - 1, 'a rule between the two groups'
    assert tools['parallels'].tip == bap.tr('Parallels Search'), "the tool's name, as the masthead has it"
    for name in ('line-numbers', 'copy', 'parallels'):
        tools[name].on_click()
    assert calls[1:] == ['line_numbers', ('copy', pages, cite), 'parallels']
    assert tools['print'].js == '() => window.print()', 'every page is on the page: printed as it is'
    assert tools['images'].js == bap.TOGGLE_IMAGES_JS
    for button in tools.values():
        assert button.tip and f'aria-label="{button.tip}"' in button.attrs, 'each named, as it is shown'


def test_a_manuscript_without_images_has_nothing_to_hide(monkeypatch):
    tools, _, _, _ = _tools(monkeypatch, has_images=False)
    assert 'images' not in tools


def test_hiding_the_images_gives_the_text_the_width_and_showing_them_takes_them_to_its_page():
    assert ".rd-pages-text-only .rd-pages-image-col { display: none; }" in bap.CSS
    js = bap.TOGGLE_IMAGES_JS
    assert "classList.toggle('rd-pages-text-only')" in js
    assert 'window.rdPanesRejoin()' in js.split("classList.toggle('rd-pages-text-only')")[1], \
        'shown again (the toggle answers false): back at the page the text is on'


def test_line_numbers_are_hidden_and_shown_without_redrawing_the_view():
    assert bap.line_numbers_js(False).endswith(f'toggle("{bap.LINE_NUMBERS_CLASS}", true);')
    assert bap.line_numbers_js(True).endswith(f'toggle("{bap.LINE_NUMBERS_CLASS}", false);')
    assert f'.{bap.LINE_NUMBERS_CLASS} .line-number-gutter {{ display: none !important; }}' in bap.CSS
    block = _all_pages_branch()
    assert block.count('show_line_numbers=True,') == 2, 'the gutters always drawn, hidden by the class'
    assert "_show_ln = bool(safe_user_get('ui.show_line_numbers', True))" in block
    assert "('' if _show_ln else f' {ALL_PAGES_NO_LINE_NUMBERS}')" in block, \
        "the reader's setting, as the single page keeps it, when the view opens"


def test_the_line_numbers_switch_is_the_single_pages_setting(monkeypatch):
    stored, ran = {'ui.show_line_numbers': True}, []
    monkeypatch.setattr(bap, 'safe_user_get', lambda key, default=None: stored.get(key, default))
    monkeypatch.setattr(bap, 'safe_user_set', lambda key, value: stored.__setitem__(key, value))
    monkeypatch.setattr(bap, 'ui', type('ui', (), {'run_javascript': staticmethod(ran.append)}))
    bap.toggle_line_numbers()
    assert stored['ui.show_line_numbers'] is False and ran == [bap.line_numbers_js(False)]
    bap.toggle_line_numbers()
    assert stored['ui.show_line_numbers'] is True and ran[-1] == bap.line_numbers_js(True)


def test_the_copy_is_every_pages_text_under_its_number_then_the_citation():
    pages = [DocumentPage(uid=f'u{n}', p_num=n, text=text, full_header='', sys_id=NLI_SYS)
             for n, text in ((1, 'first line\nsecond line'), (2, '   '), (3, 'third page'))]
    word = bap.tr('Page')
    text = bap.copy_text(pages, 'Cite as: X')
    assert text == f'{word} 1\nfirst line\nsecond line\n\n{word} 3\nthird page\n\nCite as: X'
    assert bap.copy_text(pages) == f'{word} 1\nfirst line\nsecond line\n\n{word} 3\nthird page'


def test_the_copy_goes_to_the_clipboard_without_a_citation_when_it_fails(monkeypatch):
    import asyncio
    copied = []

    async def clipboard(text, success_message=''):
        copied.append(text)

    monkeypatch.setattr(bap, 'copy_text_to_clipboard', clipboard)
    pages = _pages(1)
    asyncio.run(bap.copy_pages(pages, lambda: 'Cite as: X'))
    asyncio.run(bap.copy_pages(pages, lambda: 1 / 0))
    assert copied == [bap.copy_text(pages, 'Cite as: X'), bap.copy_text(pages)]


def test_the_view_wires_its_tools_to_the_pages_own_actions():
    block = _all_pages_branch()
    call = block[block.index('render_all_pages_tools('):]
    call = call[:call.index('.as_text())') + 1]
    for part in ('state.full_manuscript, text_size=text_size_buttons', 'on_parallels=search_for_parallels',
                 'has_images=bool(_fmv_images)', 'citation=lambda: browse_page_citation('):
        assert part in call
    assert 'folio=' not in call, "the whole manuscript's citation, not the page the view opened at"


def test_a_pages_fallback_changes_its_own_credit_under_node():
    """A page after the first that falls back to NLI changes its own credit, inside its
    ``data-credit-scope``, not the first page's (Codex on PR 403). Run by node against the real
    ``web/static/manuscript_viewer.js``; on CI a missing node fails, elsewhere it skips."""
    node = shutil.which('node')
    if not node:
        if os.environ.get('CI'):
            pytest.fail('node is not on PATH: GitHub-hosted runners ship it')
        pytest.skip('node is not installed here; CI runs this check')
    repo = Path(__file__).resolve().parents[1]
    run = subprocess.run([node, str(repo / 'tests' / 'js' / 'all_pages_credit_check.js')],
                         capture_output=True, text=True, cwd=str(repo), timeout=120)
    assert run.returncode == 0, run.stdout + run.stderr
    assert 'all 3 all-pages credit checks passed' in run.stdout
