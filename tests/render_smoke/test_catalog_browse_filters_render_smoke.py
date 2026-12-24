"""/catalog-browse: the card over the list, the chips, the domain tree, the line over the list.

The page runs on a real FjmsService over the small sidecar of tests/criteria_sidecar.py. Checked:
what each control asks the list for, that it and its chip say so, that a phrase with a comma comes
back from the address as one phrase, and what the two searches' tooltips say.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import pytest

import web.main as web_main  # noqa: F401  (registers /catalog-browse)
from nicegui import ui
from nicegui.client import Client
from nicegui.testing.user import User
from tests.render_smoke.test_catalog_browse_criteria_render_smoke import (
    A, B, _patched, _Recording, _run_with, _until, build_criteria_sidecar,
)
from web.pages import catalog_filters
from web.pages.catalog_filters import (
    CHIP_LETTERS, add_words, library_chip, named_chip, state_chip, word_chips,
)
from web.pages.catalog_rows import name_domains


class _Asked(_Recording):
    """The real service; the last question the list asked, whole."""

    asked = None

    def get_browse_results(self, *args, **kwargs):
        self.asked = {**dict(zip(('domain', 'author', 'work', 'offset', 'limit'), args)), **kwargs}
        return super().get_browse_results(*args, **kwargs)


@pytest.fixture(scope='module')
def sidecar(tmp_path_factory):
    return build_criteria_sidecar(tmp_path_factory.mktemp('card') / 'fjms.db')


def _one(user, marker):
    return user.find(marker=marker).elements.pop()


def _chips(user):
    return [e.text for e in user._client.elements.values()
            if isinstance(e, ui.button) and 'catalog-chip' in e._markers]


def _filter_sets():
    return frozenset({A}), frozenset({B})


def test_the_description_is_read_as_the_list_beside_it_says(sidecar):
    fake = _Asked(sidecar)

    async def driver(user: User) -> None:
        await user.open('/catalog-browse?all=1')
        assert await _until(lambda: fake.asked)
        mode = _one(user, 'catalog-words-mode')
        assert list(mode.options.values()) == ['Exact phrase', 'All words', 'Any of the words', 'Without the words']
        assert mode.value == 'phrase'
        for how, text, asked in (('phrase', ' two words ', ('text_all', ['two words'])),
                                 ('all', 'red green', ('text_all', ['two words', 'red', 'green'])),
                                 ('any', 'one more, another', ('text_any', ['one more', 'another'])),
                                 ('not', 'gone', ('text_not', ['gone']))):
            with user._client:
                mode.set_value(how)
            user.find(marker='catalog-words').type(text).trigger('keydown.enter')
            assert await _until(lambda: fake.asked.get(asked[0]) == asked[1]), (how, fake.asked)
            assert _one(user, 'catalog-words').value == ''
        assert _chips(user) == ['Exact phrase: two words', 'All words: red', 'All words: green',
                                'Any of the words: one more', 'Any of the words: another', 'Without the words: gone']
        went, fake.asked = [], None
        user.navigate.to = lambda target, *a, **k: went.append(target)
        user.find(marker='catalog-clear-filters').click()
        assert await _until(lambda: went)            # nothing is left on: the start page, not the whole list
        assert went == ['/catalog-browse'] and fake.asked is None

    _run_with(_patched(fake), driver)


def test_a_phrase_with_a_comma_stays_one_phrase_in_the_address(sidecar):
    fake, urls, real = _Asked(sidecar), [], Client.run_javascript

    def recording(self, code, *args, **kwargs):
        if code.startswith('history.replaceState'):
            urls.append(code)
        return real(self, code, *args, **kwargs)

    async def driver(user: User) -> None:
        await user.open('/catalog-browse?text_phrase=one%2C%20two&text_phrase=three&text_all=four,five')
        assert await _until(lambda: urls)
        assert fake.asked['text_all'] == ['one, two', 'three', 'four', 'five'], fake.asked
        assert _chips(user) == ['Exact phrase: one, two', 'Exact phrase: three', 'All words: four', 'All words: five']
        assert 'text_phrase=one%2C%20two&text_phrase=three&text_all=four%2Cfive' in urls[-1], urls[-1]

    with patch.object(Client, 'run_javascript', recording):
        _run_with(_patched(fake), driver)


def test_pgp_and_the_transcription_are_picked_from_a_menu_and_say_their_state(sidecar):
    fake, saved = _Asked(sidecar), {}

    async def driver(user: User) -> None:
        await user.open('/catalog-browse?all=1')
        assert await _until(lambda: fake.asked)
        pgp, editions = _one(user, 'catalog-pgp'), _one(user, 'catalog-editions')
        assert (pgp.text, editions.text) == ('PGP: all', 'Scholarly transcription: all')
        assert 'is-on' not in pgp.classes
        user.find(marker='catalog-pgp-has_pgp').click()
        assert await _until(lambda: fake.asked['pgp_filter'] == 'has_pgp'), fake.asked
        user.find(marker='catalog-editions-no_edition').click()
        assert await _until(lambda: fake.asked['editions_filter'] == 'no_edition'), fake.asked
        assert (pgp.text, editions.text) == ('PGP: with a record', 'Scholarly transcription: without one')
        assert 'is-on' in pgp.classes
        assert _chips(user) == ['PGP: with a record', 'Scholarly transcription: without one']
        assert (saved['catalog_pgp_filter'], saved['catalog_editions_filter']) == ('has_pgp', 'no_edition')
        # Neither search takes these two, and nothing else is on: both wait.
        assert not _one(user, 'catalog-search-in-results').enabled
        assert not _one(user, 'catalog-parallels-in-results').enabled

    _run_with(_patched(fake, safe_user_set=lambda k, v: saved.__setitem__(k, v), _get_filter_sets=_filter_sets), driver)


def test_the_tooltips_say_which_filters_a_search_does_not_apply(sidecar):
    fake = _Asked(sidecar)

    def tooltip(user, marker):
        button = _one(user, marker)
        return next(e.text for e in button.parent_slot.parent.default_slot.children if isinstance(e, ui.tooltip))

    async def driver(user: User) -> None:
        await user.open('/catalog-browse?library=CUL&pgp=yes&domain=Liturgy')
        assert await _until(lambda: _chips(user) and fake.asked)
        assert _one(user, 'catalog-search-in-results').enabled and _one(user, 'catalog-parallels-in-results').enabled
        assert tooltip(user, 'catalog-search-in-results') == 'Not applied there: PGP'
        assert tooltip(user, 'catalog-parallels-in-results') == 'Not applied there: Library, PGP'

    from tests.render_smoke.test_catalog_browse_criteria_render_smoke import _meta, state
    from tests.criteria_sidecar import UNIVERSE
    meta = _meta()
    meta.csv_bank = {sid: {'library_code': 'CUL'} for sid in UNIVERSE}
    _run_with(_patched(fake, _get_filter_sets=_filter_sets) + [patch.object(state, 'meta_mgr', meta)], driver)


def test_a_domain_is_chosen_in_the_tree_and_a_second_press_lets_it_go(sidecar):
    fake = _Asked(sidecar)
    hierarchy = {'Liturgy': {'parent_domain_heb': 'תפילה', 'count': 1500, 'children': [
        {'domain': 'Other', 'domain_heb': 'אחר', 'count': 3}]}, 'Piyyut': {'count': 2, 'children': [
            {'domain': 'Other', 'domain_heb': 'אחר', 'count': 1}]}}
    fake.get_domain_hierarchy = lambda: hierarchy

    async def driver(user: User) -> None:
        await user.open('/catalog-browse?domain=Other%20(Liturgy)')
        assert await _until(lambda: fake.asked)
        tree = _one(user, 'catalog-domain-tree')
        assert tree.props['nodes'][0]['count'] == '1,500'
        assert tree.props['selected'] == '/Liturgy/Other' and '/Liturgy' in tree.props['expanded']
        assert _chips(user) == ['Domain: Other (Liturgy)']

        def press(key):
            with user._client:
                for listener in list(tree._event_listeners.values()):
                    if listener.type == 'update:selected':
                        from nicegui import events
                        events.handle_event(listener.handler, events.GenericEventArguments(
                            sender=tree, client=user._client, args=key))
        press('/Piyyut/Other')           # "Other" stands under several, and is another list under each
        assert await _until(lambda: fake.asked.get('domain') == 'Other (Piyyut)'), fake.asked
        press('/Piyyut')
        assert await _until(lambda: fake.asked.get('domain') == 'Piyyut'), fake.asked
        assert _chips(user) == ['Domain: Piyyut']
        user.find(marker='catalog-pgp-has_pgp').click()
        assert await _until(lambda: fake.asked['pgp_filter'] == 'has_pgp'), fake.asked
        press(None)
        assert await _until(lambda: not fake.asked.get('domain')), fake.asked
        assert _chips(user) == ['PGP: with a record']

    _run_with(_patched(fake, _get_filter_sets=_filter_sets, safe_user_set=lambda k, v: None), driver)


def test_the_authors_and_the_works_follow_every_filter(sidecar):
    fake, names = _Asked(sidecar), []
    authors, works = fake.get_browse_authors, fake.get_browse_works

    def noted(kind, read):
        def reading(*args, **filters):
            names.append((kind, args, filters))
            return read(*args, **filters)
        return reading
    fake.get_browse_authors, fake.get_browse_works = noted('authors', authors), noted('works', works)

    async def driver(user: User) -> None:
        await user.open('/catalog-browse?domain=Liturgy&text_any=one')
        assert await _until(lambda: [kind for kind, *_ in names] == ['authors', 'works']), names
        user.find(marker='catalog-pgp-has_pgp').click()
        assert await _until(lambda: len(names) == 4), names
        listed = {k: v for k, v in fake.asked.items() if k not in ('domain', 'author', 'work', 'offset', 'limit')}
        assert listed['pgp_filter'] == 'has_pgp' and listed['text_any'] == ['one']
        # The same question as the list's, so that a name's number is what choosing it lists.
        assert names[2] == ('authors', ('Liturgy',), {**listed, 'chosen': None})
        assert names[3] == ('works', ('Liturgy', None), {**listed, 'chosen': None})

    _run_with(_patched(fake, _get_filter_sets=_filter_sets, safe_user_set=lambda k, v: None), driver)


def test_a_fetch_that_failed_offers_to_try_again(sidecar):
    fake = _Asked(sidecar)
    answers = ['fails']

    async def driver(user: User) -> None:
        await user.open('/catalog-browse?all=1')
        assert await _until(lambda: any(isinstance(e, ui.button) and e.text == 'Retry'
                                        for e in user._client.elements.values()))
        user.find(kind=ui.button, content='Retry').click()
        assert await _until(lambda: 'shelfmarks' in _one(user, 'catalog-count').text)

    results = fake.get_browse_results

    def failing_once(*args, **kwargs):
        if answers:
            answers.clear()
            raise RuntimeError('the list cannot be read')
        return results(*args, **kwargs)
    fake.get_browse_results = failing_once
    _run_with(_patched(fake), driver)


# ── The domains ────────────────────────────────────────────────────

def test_the_domains_are_counted_without_what_is_not_in_the_corpus_once_that_is_read(monkeypatch):
    class Service:
        def get_domain_hierarchy(self, universe=None):
            return {'Liturgy': {'count': 2 if universe else 3, 'children': []}}

    class Corpus:
        corpus_sys_ids = staticmethod(lambda: frozenset({A, B}))

    monkeypatch.setattr(catalog_filters, '_COUNTED', {})
    service = Service()
    assert catalog_filters.domains_now(service)['Liturgy']['count'] == 3
    catalog_filters.prewarm_domains(service, Corpus)
    assert catalog_filters.domains_now(service)['Liturgy']['count'] == 2
    assert catalog_filters.domains_now(Service())['Liturgy']['count'] == 3       # another file's service


def test_a_rows_other_says_of_which_domain_it_is():
    asked = []

    def records(sys_ids):
        asked.append(sys_ids)
        return {A: [{'domain': 'Other', 'parent_domain': 'Kabbalah'}, {'domain': 'Medicine', 'parent_domain': 'Sciences'},
                    {'domain': 'Other', 'parent_domain': 'Kabbalah'}]}
    rows = [{'sys_id': A, 'domains': ['Other', 'Medicine']}, {'sys_id': B, 'domains': ['Medicine']}, {'sys_id': 'C'}]
    service = SimpleNamespace(get_domains_for_sys_ids=records)
    name_domains(rows, service)
    assert [r.get('domains') for r in rows] == [['Other (Kabbalah)', 'Medicine'], ['Medicine'], None]
    assert asked == [[A]]
    name_domains(rows[1:], service)
    assert asked == [[A]]                    # nothing unclear: nothing read
    unread = [{'sys_id': A, 'domains': ['Other']}]
    name_domains(unread, SimpleNamespace(get_domains_for_sys_ids=lambda _ids: {}))
    assert unread[0]['domains'] == ['Other']


# ── The words of the chips ─────────────────────────────────────────

@pytest.fixture
def english(monkeypatch):
    monkeypatch.setattr(catalog_filters, 'tr', lambda s: s)


def test_a_phrase_is_kept_with_all_words_and_called_a_phrase(english):
    words, phrases = {'all': [], 'any': [], 'not': []}, []
    assert add_words('a b', 'phrase', words, phrases) and add_words('c', 'all', words, phrases)
    assert not add_words('  ', 'phrase', words, phrases)
    assert (words['all'], phrases) == (['a b', 'c'], ['a b'])
    assert add_words('c', 'phrase', words, phrases)       # asked again, as a phrase
    assert (words['all'], phrases) == (['a b', 'c'], ['a b', 'c'])
    assert add_words('c', 'all', words, phrases) and phrases == ['a b']
    taken = []
    for chip in word_chips(words, phrases, lambda *of: taken.append(of)):
        chip.remove()
    assert taken == [('all', 'a b'), ('all', 'c')]


def test_a_chip_shortens_a_long_name_and_keeps_the_whole_of_it(english):
    long = 'x' * (CHIP_LETTERS + 5)
    chip = named_chip('Work', long, None)
    assert chip.text.endswith('…') and len(chip.text) == len('Work: ') + CHIP_LETTERS
    assert chip.whole == f'Work: {long}'
    assert not named_chip('Work', 'short', None).whole


def test_what_leaves_manuscripts_out_is_marked(english):
    assert [c.out for c in word_chips({'all': ['a'], 'any': ['b'], 'not': ['c']}, [], None)] == [False, False, True]
    assert library_chip(['CUL'], 'hide', None).out and not library_chip(['CUL'], 'show_only', None).out
    assert library_chip(['CUL', 'JTS'], 'hide', None).text == 'Library: CUL, JTS'
    many = library_chip(['CUL', 'JTS', 'BL', 'AIU'], 'hide', None)
    assert (many.text, many.whole) == ('Library: 4 left out', 'Library: CUL, JTS, BL, AIU')
    assert state_chip(catalog_filters.PGP_STATES, 'no_pgp', None).out
    assert not state_chip(catalog_filters.EDITION_STATES, 'has_edition', None).out
