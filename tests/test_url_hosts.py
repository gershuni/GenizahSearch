# -*- coding: utf-8 -*-
"""shared/url_hosts.py: a library is recognised by the URL's host name, never by
its text appearing somewhere in the URL; and no caller tests the text again."""
from __future__ import annotations

import os
import re
import subprocess

import pytest

from shared.url_hosts import (CAMBRIDGE_HOSTS, MANCHESTER_HOSTS, OXFORD_HOSTS, PRINCETON_HOSTS,
                              is_on_host, url_host)

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.mark.parametrize('url, domains, expected', [
    ('https://cudl.lib.cam.ac.uk/view/MS-TS-00012-00123/1', CAMBRIDGE_HOSTS, True),
    ('HTTPS://CUDL.LIB.CAM.AC.UK/view/x', CAMBRIDGE_HOSTS, True),
    ('cudl.lib.cam.ac.uk/view/x', CAMBRIDGE_HOSTS, True),          # no scheme
    ('https://cudl.lib.cam.ac.uk./view/x', CAMBRIDGE_HOSTS, True),  # trailing dot
    ('https://cudl.lib.cam.ac.uk:443/view/x', CAMBRIDGE_HOSTS, True),
    # Cambridge's image server: the host its IIIF manifests serve every image from.
    ('https://images.lib.cam.ac.uk/iiif/MS-TS-00012-00008-000-00001.jp2', CAMBRIDGE_HOSTS, True),
    ('https://images.lib.cam.ac.uk/iiif/MS-TS-00012-00008-000-00001.jp2/full/2000,/0/default.jpg',
     CAMBRIDGE_HOSTS, True),
    ('https://hebrew.bodleian.ox.ac.uk/x', OXFORD_HOSTS, True),
    ('https://digital.bodleian.ox.ac.uk/objects/x', OXFORD_HOSTS, True),
    ('https://luna.manchester.ac.uk/luna/servlet/x', MANCHESTER_HOSTS, True),
    ('https://iiif-cloud.princeton.edu/iiif/x', PRINCETON_HOSTS, True),
    ('https://figgy.princeton.edu/concern/x', PRINCETON_HOSTS, True),
    # The domain's text elsewhere in the URL is not the host.
    ('https://elsewhere.example/?u=cudl.lib.cam.ac.uk', CAMBRIDGE_HOSTS, False),
    ('https://elsewhere.example/cudl.lib.cam.ac.uk/x', CAMBRIDGE_HOSTS, False),
    ('https://cudl.lib.cam.ac.uk.elsewhere.example/x', CAMBRIDGE_HOSTS, False),
    ('https://notcudl.lib.cam.ac.uk/x', CAMBRIDGE_HOSTS, False),
    ('https://cudl.lib.cam.ac.uk@elsewhere.example/x', CAMBRIDGE_HOSTS, False),
    ('https://images.lib.cam.ac.uk.elsewhere.example/x.jp2', CAMBRIDGE_HOSTS, False),
    ('https://elsewhere.example/?u=images.lib.cam.ac.uk', CAMBRIDGE_HOSTS, False),
    ('', CAMBRIDGE_HOSTS, False),
    (None, CAMBRIDGE_HOSTS, False),
    ('http://[bad', CAMBRIDGE_HOSTS, False),
])
def test_is_on_host(url, domains, expected):
    assert is_on_host(url, domains) is expected


def test_url_host():
    assert url_host('https://Hebrew.Bodleian.ox.ac.uk/x') == 'hebrew.bodleian.ox.ac.uk'
    assert url_host('/relative/path') == ''
    assert url_host('not a url') == ''


@pytest.mark.parametrize('url, provider', [
    ('https://cudl.lib.cam.ac.uk/iiif/MS-TS-1', 'cambridge'),
    # A Cambridge image as a CUDL manifest gives it, with no external_provider recorded.
    ('https://images.lib.cam.ac.uk/iiif/MS-TS-00012-00008-000-00001.jp2', 'cambridge'),
    ('https://digital.bodleian.ox.ac.uk/iiif/image/x', 'oxford'),
    ('https://luna.manchester.ac.uk/luna/x', 'manchester'),
    ('https://iiif-cloud.princeton.edu/iiif/2/x', 'jts'),
    ('https://elsewhere.example/?cudl.lib.cam.ac.uk', None),
])
def test_desktop_viewer_names_the_library_by_host(url, provider):
    pytest.importorskip('PyQt6')
    from desktop.viewers import detect_external_provider
    assert detect_external_provider({'images_ext': [{'url': url}]}) == provider


# An image on Cambridge's image server is Cambridge's, but it names no CUDL item: the item a
# record links to is decided from CUDL addresses alone (shared/cudl_identity.py).
IMAGE_SERVER_LINK = 'https://images.lib.cam.ac.uk/iiif/MS-TS-00012-00008'


def test_an_image_server_address_names_no_cudl_item():
    from shared.cudl_identity import label_from_url
    from shared.url_hosts import CUDL_HOSTS
    assert not is_on_host(IMAGE_SERVER_LINK, CUDL_HOSTS)
    assert label_from_url(IMAGE_SERVER_LINK) is None
    assert label_from_url('https://cudl.lib.cam.ac.uk/iiif/MS-TS-00012-00008') == 'MS-TS-00012-00008'


@pytest.mark.parametrize('link, cudl', [
    ('https://cudl.lib.cam.ac.uk/view/MS-TS-00012-00008', True),
    (IMAGE_SERVER_LINK, False),
])
def test_only_a_cudl_address_is_the_catalogues_cudl_link(monkeypatch, link, cudl):
    """MARC 856: the NLI catalogue's online link counts as its link to a CUDL item only on CUDL."""
    from types import SimpleNamespace

    import shared.metadata_manager as mm_mod
    marc = ('<marc:record xmlns:marc="http://www.loc.gov/MARC21/slim">'
            f'<marc:datafield tag="856"><marc:subfield code="u">{link}</marc:subfield></marc:datafield>'
            '</marc:record>')
    monkeypatch.setattr(mm_mod._nli_store, 'metadata_store_get', lambda *a, **k: None)
    monkeypatch.setattr(mm_mod._nli_store, 'metadata_store_put', lambda *a, **k: None)
    monkeypatch.setattr(mm_mod, '_nli_circuit_is_open', lambda: False)
    monkeypatch.setattr(mm_mod, '_nli_record_success', lambda **k: None)
    mm = mm_mod.MetadataManager.__new__(mm_mod.MetadataManager)   # no catalogue, no network
    monkeypatch.setattr(mm, '_make_session', lambda: None, raising=False)
    monkeypatch.setattr(mm, '_library_get', lambda *a, **k: SimpleNamespace(status_code=200, text=marc),
                        raising=False)
    result = mm.fetch_marc_data('990000000000856001')
    assert result['online_link']['url'] == link
    assert result['external_iiif_link'] == (link if cudl else None)


_HOST_TEXT_TEST = re.compile(
    r"""['"][a-z0-9.-]*(cam\.ac\.uk|bodleian|manchester\.ac\.uk|princeton\.edu)[a-z0-9.-]*['"]\s+(not\s+)?in\b""")


def test_no_caller_tests_a_library_host_as_text():
    files = subprocess.run(['git', 'ls-files', '*.py'], cwd=REPO, capture_output=True,
                           encoding='utf-8', check=True).stdout.split()
    found = []
    for path in files:
        if path.startswith('tests/') or path == 'shared/url_hosts.py':
            continue
        with open(os.path.join(REPO, path), encoding='utf-8', errors='replace') as fh:
            for number, line in enumerate(fh, 1):
                if _HOST_TEXT_TEST.search(line):
                    found.append(f'{path}:{number}: {line.strip()}')
    assert not found, 'use shared.url_hosts.is_on_host:\n' + '\n'.join(found)
