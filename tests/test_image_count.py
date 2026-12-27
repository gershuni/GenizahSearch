# -*- coding: utf-8 -*-
"""How many images a manuscript has, as Browse numbers them (``shared.shelfmark_tree_details.image_count``):
the choice of an image in the Community form, and the arrows beside a post's picture.

The number of the index's pages is not it: a manuscript without a transcription has none there, and an image
without text has no page, so the last page's number can be past the number of pages.
"""
from __future__ import annotations

import pytest

from shared.shelfmark_tree_details import image_count, page_image_urls
from tests.image_count_fakes import SYS, Library, index_of


def _count(pages, library, volume_ie='', volume=1):
    return image_count(SYS, library, index_of(pages, library), volume_ie, volume)


def test_a_manuscript_without_a_transcription_has_the_images_of_the_librarys_list():
    library = Library({1: 5})
    assert _count({}, library) == 5 and library.asked == [1]


@pytest.mark.parametrize('numbers,count', [((1, 2, 3), 3), ((1, 2, 4), 4), ((2, 3, 4, 6), 6), ((1,), 1), ((3,), 3)])
def test_the_count_goes_to_the_last_pages_number(numbers, count):
    library = Library({1: 9})
    assert _count({'IE10': numbers}, library) == count
    assert library.asked == []                          # the index knows: the library is not asked


def test_a_volume_has_its_own_images():
    pages, library = {'IE10': range(1, 9), 'IE20': (2, 3)}, Library({1: 8, 2: 3})
    assert _count(pages, library, 'IE20', 2) == 3 and _count(pages, library, 'IE10', 1) == 8
    assert library.asked == []


def test_a_volume_the_index_lacks_is_counted_in_the_library_and_not_as_the_other_volumes():
    """Browse answers for it with the pages of all the volumes together."""
    library = Library({1: 8, 3: 2})
    assert _count({'IE10': range(1, 9), 'IE20': (1, 2, 3)}, library, 'IE30', 3) == 2 and library.asked == [3]


def test_volumes_run_together_are_counted_as_the_librarys_first():
    """No volume is named and the page numbers repeat: each volume has its own image 1."""
    library = Library({1: 3, 2: 2})
    assert _count({'IE10': (1, 2, 3), 'IE20': (1, 2)}, library) == 3 and library.asked == [1]


def test_what_is_not_known_is_0_and_may_be_known_the_next_time():
    library = Library({1: 5}, down=1)
    assert [_count({}, library), _count({}, library)] == [0, 5]
    assert _count({}, Library({})) == 0                 # the library has no images of it
    assert image_count(SYS, None, None) == 0


def test_an_index_that_fails_is_not_a_manuscript_without_images():
    """The caller says so and asks again; it is not taken for a manuscript without a transcription."""
    library = Library({1: 5})
    engine = index_of({}, library)

    def fails(*_a, **_k):
        raise OSError('the index is being replaced')
    engine.get_browse_page = fails
    with pytest.raises(OSError):
        image_count(SYS, library, engine)


def test_the_list_of_a_volumes_images_is_that_volumes():
    library = Library({1: 3, 2: 1})
    assert len(page_image_urls(SYS, library)) == 3 and len(page_image_urls(SYS, library, volume=2)) == 1
    assert library.asked == [1, 2]
