# -*- coding: utf-8 -*-
"""Where Browse by Identification begins: the choices (``shared/catalog_start.py``), the address of
each one's list and the way back to the last list (``web/pages/catalog_start.py``)."""
from __future__ import annotations

import json
from urllib.parse import parse_qs, urlsplit

import pytest

from shared import catalog_start
from shared.catalog_criteria import clean_criteria
from shared.genizah_translations import TRANSLATIONS
from web.pages import catalog_start as page


def test_every_choice_is_one_filter_and_has_a_name_in_hebrew():
    assert len({c.key for c in catalog_start.CHOICES}) == len(catalog_start.CHOICES)
    for choice in catalog_start.CHOICES:
        assert choice.kind in ('domain', 'author', 'work', 'criteria')
        assert TRANSLATIONS.get(choice.label), choice.label
        if choice.kind == 'criteria':
            clean, problems = clean_criteria(choice.criteria, strict=False)[:2]
            assert clean and not problems, (choice.label, problems)
    for subject in catalog_start.SUBJECTS:
        left, top, right, bottom = subject.crop
        assert subject.sample and 0 <= left < right <= 1 and 0 <= top < bottom <= 1


def test_every_subject_has_its_picture_with_the_code():
    """``scripts/build_subject_pictures.py`` writes them; the part of the image each shows keeps its shape."""
    from PIL import Image
    files = {catalog_start.picture_file(c) for c in catalog_start.SUBJECTS}
    assert files == set(catalog_start.PICTURES.iterdir())            # none missing, none left over
    for file in files:
        with Image.open(file) as image:
            assert image.format == 'JPEG' and image.width == 640 and image.height > 250, file.name
        assert file.stat().st_size < 120_000, file.name


def test_the_numbers_are_the_lists_own_under_what_the_reader_has_on():
    asked = []

    class Service:
        def get_browse_results(self, **filters):
            asked.append(filters)
            if filters.get('domain') == 'Letters':
                raise RuntimeError('locked')
            if filters.get('author') == '660':
                return {'results': [], 'total': 0, 'error': 'not read'}
            return {'results': [], 'total': len(asked)}

    found = catalog_start.numbers(Service(), {'library_codes': ['CUL']}, universe='everything')
    assert set(found) == {catalog_start.ALL} | {c.key for c in catalog_start.CHOICES}
    assert found['domain', 'Letters'] is None and found['author', '660'] is None      # these two alone
    assert sum(n is None for n in found.values()) == 2
    assert all(f['library_codes'] == ['CUL'] and f['universe'] == 'everything' and f['limit'] == 1 for f in asked)
    assert not set(asked[0]) & {'domain', 'author', 'work', 'criteria'}                # the whole list


def test_a_choices_address_is_the_list_it_counted():
    from web.pages.catalog_browse import criteria_from_address
    for choice in catalog_start.CHOICES:
        query = {k: v[0] for k, v in parse_qs(urlsplit(page.address(choice)).query).items()}
        if choice.kind == 'criteria':
            criteria, problems = criteria_from_address(query)
            assert not problems and criteria == clean_criteria(choice.criteria, strict=False)[0], choice.label
        else:
            assert query == {choice.kind: choice.value}


@pytest.mark.parametrize('kept, back', [
    ({'query': '?domain=Letters', 'label': 'Letters', 'lang': 'en'}, ('/catalog-browse?domain=Letters', 'Letters')),
    ({'query': '?domain=Letters', 'label': 'מכתבים', 'lang': 'he'}, ('/catalog-browse?domain=Letters', '')),
    ({'query': '//elsewhere.example', 'label': 'x', 'lang': 'en'}, None),
    ({'query': '?a="onclick=', 'label': 'x', 'lang': 'en'}, None),
    ({'query': '?domain=Letters', 'label': 7, 'lang': 'en'}, None),
    ([1], None), (None, None),
])
def test_what_the_browser_kept_is_read_with_care(kept, back):
    """It is the browser's own store: only an address of this page is made a link."""
    assert page.read_last(json.dumps(kept), 'en') == back


@pytest.mark.parametrize('kept', ['', None, '{', 5])
def test_nothing_readable_is_no_last_list(kept):
    assert page.read_last(kept, 'en') is None
