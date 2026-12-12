# -*- coding: utf-8 -*-
"""What a new search opens with (web/search_defaults.py) and when it applies
(web/search_bootstrap.py::resolve_search_bootstrap's ``default_mode``)."""
import pytest

from web import search_defaults as d
from web.search_bootstrap import resolve_search_bootstrap


class Store(dict):
    def get_(self, key, default=None):
        return self.get(key, default)

    def put(self, key, value):
        self[key] = value
        return True


def test_a_level_is_variants_under_the_slider_and_last_sets_nothing():
    assert d.checked_mode('variants_maximum', use_slider=False) == 'variants_maximum'
    assert d.checked_mode('variants_maximum', use_slider=True) == 'variants'
    assert d.checked_mode(d.LAST, use_slider=False) is None
    assert d.checked_mode(None, use_slider=False) is None
    # Not a choice of the Settings list: Title, Catalog, Regex, junk.
    for value in ('Title', 'Catalog', 'Regex', 'pgp_tags', 3, ''):
        assert d.checked_mode(value, use_slider=False) is None, value


def test_the_choices_offer_the_levels_only_without_the_slider():
    assert list(d.mode_choices(False)) == [d.LAST, 'exact', 'variants', 'variants_extended',
                                           'variants_maximum', 'fuzzy', 'responsa']
    assert list(d.mode_choices(True)) == [d.LAST, 'exact', 'variants', 'fuzzy', 'responsa']


def test_sources_default_is_all_unless_an_offered_choice_is_kept():
    s = Store()
    offered = ('all', 'editions', 'automatic')
    assert d.default_sources(offered, s.get_) == 'all'
    s[d.SOURCES_KEY] = 'automatic'
    assert d.default_sources(offered, s.get_) == 'automatic'
    # A translation choice where the translations are not served falls back to All.
    s[d.SOURCES_KEY] = 'translations'
    assert d.default_sources(offered, s.get_) == 'all'


def test_parallels_defaults_only_what_is_set_and_valid():
    s = Store({d.METHOD_KEY: 'chunk', d.AXIS_KEYS['width']: 'wide-40', d.AXIS_KEYS['depth']: 'bogus'})
    assert d.parallels_defaults(s.get_) == {'method': 'chunk', 'width': 'wide-40'}
    assert d.parallels_defaults(Store().get_) == {}


def test_the_page_order_and_its_start_values():
    """The Settings lists are the Parallels page's own, in its order, and each starts where it does."""
    widths = [v for v, _ in dict((a, c) for a, _l, _h, c in d.PASSAGE_AXES)['width']]
    assert widths == ['standard-40', 'wide-40', 'wider-40', 'widest-40', 'max-40']
    for axis, _label, _help, choices in d.PASSAGE_AXES:
        assert d.PAGE_START[axis] in dict(choices), axis
    assert d.PAGE_START['method'] == d.PARALLELS_METHODS[0][0]


@pytest.mark.parametrize('key, value', [
    (d.MODE_KEY, d.LAST), (d.SOURCES_KEY, 'all'), (d.METHOD_KEY, 'passage'),
    (d.AXIS_KEYS['width'], 'widest-40'), (d.AXIS_KEYS['length'], 'normal'),
    (d.AXIS_KEYS['depth'], 'normal'),
])
def test_choosing_what_the_page_starts_with_removes_the_default(key, value):
    s = Store({key: 'something'})
    d.set_default(key, value, s.put)
    assert s[key] is None


def test_a_real_choice_is_kept_and_clear_removes_every_default():
    s = Store()
    d.set_default(d.MODE_KEY, 'fuzzy', s.put)
    d.set_default(d.AXIS_KEYS['length'], 'short', s.put)
    assert s[d.MODE_KEY] == 'fuzzy' and s[d.AXIS_KEYS['length']] == 'short'
    d.clear_defaults(s.put)
    assert all(s[k] is None for k in d.KEYS)
    with pytest.raises(KeyError):
        d.set_default('search_mode', 'exact', s.put)   # the last-used key is never written here


def _boot(**kw):
    args = dict(initial_query=None, initial_tag=None, initial_mode=None, initial_domain=None,
                from_browse=None, saved_mode='Title', saved_query='', saved_results_count=0,
                use_slider=False)
    args.update(kw)
    return resolve_search_bootstrap(**args)


def test_without_a_default_nothing_changes():
    assert _boot()['mode'] == 'Title'                                  # last used
    assert _boot(initial_query='שלום')['mode'] == 'exact'              # a q= link
    assert _boot(default_mode=None, initial_query='שלום')['mode'] == 'exact'


def test_a_new_search_opens_in_the_default():
    # A page with nothing to restore, and a q= link without mode= (the go-to boxes).
    assert _boot(default_mode='variants_extended')['mode'] == 'variants_extended'
    assert _boot(default_mode='fuzzy', initial_query='שלום')['mode'] == 'fuzzy'


def test_a_page_with_its_own_search_keeps_its_mode():
    # The last search to restore (its query, or its rows).
    assert _boot(default_mode='fuzzy', saved_query='ישן')['mode'] == 'Title'
    assert _boot(default_mode='fuzzy', saved_results_count=3)['mode'] == 'Title'
    # A link with mode=, a tag, a domain link, a search from Browse.
    assert _boot(default_mode='fuzzy', initial_query='א', initial_mode='Title')['mode'] == 'Title'
    assert _boot(default_mode='fuzzy', initial_tag='letter')['mode'] == 'pgp_tags'
    assert _boot(default_mode='fuzzy', initial_query='א', initial_domain='x')['mode'] == 'exact'
    assert _boot(default_mode='fuzzy', initial_query='א', from_browse=1)['mode'] == 'exact'
    # Back to a search stamped before runs had codes (q only, rows saved).
    back = _boot(default_mode='fuzzy', initial_query='ישן', saved_query='ישן', saved_results_count=2)
    assert back['mode'] == 'Title' and back['restore_saved_results']


def test_the_default_does_not_change_what_is_restored():
    plain = _boot(initial_query='שלום')
    with_default = _boot(initial_query='שלום', default_mode='variants')
    assert {k: v for k, v in plain.items() if k != 'mode'} == \
        {k: v for k, v in with_default.items() if k != 'mode'}


def test_the_other_defaults_apply_where_the_address_names_no_settings():
    # A page with no address (a run it shows again still shows its own), a go-to box's link.
    assert _boot()['defaults_apply'] and _boot(saved_query='ישן')['defaults_apply']
    assert _boot(initial_query='שלום')['defaults_apply']
    # A link with mode=, a tag, a domain link, a search from Browse, Back.
    assert not _boot(initial_query='א', initial_mode='Title')['defaults_apply']
    assert not _boot(initial_tag='letter')['defaults_apply']
    assert not _boot(initial_query='א', initial_domain='x')['defaults_apply']
    assert not _boot(initial_query='א', from_browse=1)['defaults_apply']
    assert not _boot(initial_query='ישן', saved_query='ישן', saved_results_count=2)['defaults_apply']
