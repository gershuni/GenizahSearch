# -*- coding: utf-8 -*-
"""A community join's fragment ids are checked when read and encoded where they are drawn.

A `fragment_joins` row is written by its author, so its `fragment_a_sys_id` /
`fragment_b_sys_id` are kept only when all of each is a corpus system number
(`web/components/joins_panel.py::_corpus_sys_id`); the Reading Desk's image fallback goes in
an attribute of its own (`web/pages/browse_desk_images.py::_image_html`), and Browse's
"View whole document" images escape theirs.
"""
from __future__ import annotations

import ast
import os
from html.parser import HTMLParser

import pytest

from web.components import joins_panel
from web.pages.browse_desk_images import _image_html

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
GOOD = '990012345670205171'
OTHER = '990012345680205171'
PAYLOAD = "x'-alert(1)-'\" onerror=\"alert(1)"


def _no_io(monkeypatch, joins):
    monkeypatch.setattr('web.components.joins_panel.get_fragment_joins', lambda **kwargs: joins)
    monkeypatch.setattr('web.components.joins_panel.state', type('S', (), {'meta_mgr': None})())
    import shared.document_service as ds
    monkeypatch.setattr(ds, 'get_document_for_fragment', lambda sid: None)
    monkeypatch.setattr(ds, 'get_fragments_for_document', lambda pgpid: [])
    import shared.fjms_service as fjms

    class _FakeSvc:
        def is_available(self):
            return False

        def get_join_group(self, sid):
            return []
    monkeypatch.setattr(fjms, 'get_fjms_service', lambda **kw: _FakeSvc())
    with joins_panel._joins_cache_lock:
        joins_panel._joins_cache.clear()


@pytest.mark.parametrize('value,kept', [
    (GOOD, GOOD), (f' {GOOD} ', GOOD), (GOOD + PAYLOAD, ''), (PAYLOAD, ''), ('970012345601234567', ''),
    ('12345', ''), ('', ''), (None, ''), (990012345670205171, ''),
])
def test_only_a_corpus_system_number_is_kept(value, kept):
    assert joins_panel._corpus_sys_id(value) == kept


def test_a_join_row_with_a_bad_id_gives_no_fragment_detail(monkeypatch):
    _no_io(monkeypatch, [{
        'id': 'j1', 'fragment_a_shelfmark': 'T-S 1.1', 'fragment_b_shelfmark': 'T-S 2.2',
        'fragment_a_sys_id': GOOD, 'fragment_b_sys_id': PAYLOAD, 'join_type': 'physical',
    }, {
        'id': 'j2', 'fragment_a_shelfmark': 'T-S 1.1', 'fragment_b_shelfmark': 'T-S 3.3',
        'fragment_a_sys_id': GOOD, 'fragment_b_sys_id': OTHER, 'join_type': 'physical',
    }])
    result = joins_panel.fetch_connected_fragments(document_id=GOOD, force_refresh=True)
    ids = [d['document_id'] for d in result['fragment_details']]
    assert ids == [GOOD, OTHER]
    assert all(PAYLOAD not in str(d) for d in result['fragment_details'])


class _Attrs(HTMLParser):
    def handle_starttag(self, tag, attrs):
        self.tag, self.attrs = tag, dict(attrs)


def test_the_desk_image_fallback_is_data_not_code():
    html = _image_html({'viewer_id': 'rd-1', 'url': f'/api/nli_image_by_sysid/{PAYLOAD}?page=0',
                        'fallback': f'/api/oxford_image/{PAYLOAD}?page=0'}, '300px')
    parser = _Attrs()
    parser.feed(html)
    attrs = parser.attrs
    assert parser.tag == 'img'
    assert set(attrs) >= {'id', 'src', 'data-fallback', 'onerror'}
    assert attrs['data-fallback'] == f'/api/oxford_image/{PAYLOAD}?page=0'
    assert attrs['src'] == f'/api/nli_image_by_sysid/{PAYLOAD}?page=0'
    assert 'alert' not in attrs['onerror'] and 'this.dataset.fallback' in attrs['onerror']


def test_a_desk_image_without_a_fallback_only_hides():
    parser = _Attrs()
    parser.feed(_image_html({'viewer_id': 'rd-1', 'url': '', 'fallback': ''}, '300px'))
    assert parser.attrs['onerror'] == "this.style.display='none'" and 'data-fallback' not in parser.attrs


def test_browse_whole_document_images_escape_their_values():
    """The dialog's <img> (create_browse_page) escapes its src and the id in its handler."""
    with open(os.path.join(REPO, 'web', 'pages', 'browse.py'), encoding='utf-8') as fh:
        source = fh.read()
    assert '<img src="{html_module.escape(img_src, quote=True)}"' in source
    assert 'safe_sid = html_module.escape(json.dumps(frag_sid)[1:-1]' in source
    assert 'safe_sid = frag_sid.replace(' not in source
    ast.parse(source)
