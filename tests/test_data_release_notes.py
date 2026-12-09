"""Every data release carries the CC BY credit of the transcriptions it hands on: in its notes
when it is created, and brought up to date the next time something is published to it."""
import json
import subprocess

from scripts import data_release_client as drc
from shared.export_utils import MIDRASH_INLINE_CITATION, MIDRASH_LICENCE_URL


class Recorder(drc.GhClient):
    """The real client with ``gh`` replaced: ``body`` is the release's notes, None when the
    release is not there."""

    def __init__(self, body=None):
        super().__init__('owner/repo')
        self.body = body
        self.calls = []

    def _gh(self, *args, capture=True):
        self.calls.append(args)
        if args[0] == 'api':
            if self.body is None:
                raise subprocess.CalledProcessError(1, 'gh')
            return json.dumps({'body': self.body})
        return ''


def test_the_notes_hold_the_full_citation_and_the_licence():
    notes = drc.release_notes()
    assert MIDRASH_INLINE_CITATION in notes and MIDRASH_LICENCE_URL in notes
    assert 'unchanged' in notes and 'search index' in notes


def test_the_offline_notes_say_how_to_install_without_internet_in_both_languages():
    from shared.genizah_translations import TRANSLATIONS
    notes = drc.offline_release_notes('GenizahSearchPro_V12.0.0_Setup.exe')
    assert notes.count('GenizahSearchPro_V12.0.0_Setup.exe') == 2           # English, then Hebrew
    assert 'without internet' in notes and 'בלי אינטרנט' in notes
    assert 'Settings → Data → Manage data... → From a folder or zip file...' in notes
    assert ' ← '.join(TRANSLATIONS[s] for s in ('Settings', 'Data', 'Manage data...',
                                                 'From a folder or zip file...')) in notes
    for set_name in ('index', 'databases', 'letter-level', 'visual', 'corpus'):
        assert set_name in notes
    assert MIDRASH_INLINE_CITATION in notes and MIDRASH_LICENCE_URL in notes
    plain = drc.offline_release_notes()
    assert '_Setup.exe' not in plain and 'newest program release' in plain


def test_given_notes_are_the_ones_written():
    client = Recorder(body=None)
    client.ensure_release('offline-3', 'Offline data pack 3', notes='other notes')
    create = client.calls[-1]
    assert create[create.index('--notes') + 1] == 'other notes'
    same = Recorder(body='other notes')
    same.ensure_release('offline-3', notes='other notes')
    assert [c[0] for c in same.calls] == ['api']


def test_a_new_release_is_created_as_a_prerelease_with_the_notes():
    client = Recorder(body=None)
    client.ensure_release('offline-3', 'Offline data pack 3')
    create = client.calls[-1]
    assert create[:2] == ('release', 'create') and '--prerelease' in create
    assert create[create.index('--notes') + 1] == drc.release_notes()
    assert create[create.index('--title') + 1] == 'Offline data pack 3'


def test_a_release_with_older_notes_gets_the_credit_and_one_that_has_it_is_left_alone():
    old = Recorder(body='Research data for GenizahSearch Pro (desktop).')
    old.ensure_release('data-latest')
    edit = old.calls[-1]
    assert edit[:3] == ('release', 'edit', 'data-latest')
    assert edit[edit.index('--notes') + 1] == drc.release_notes()

    current = Recorder(body=drc.release_notes())
    current.ensure_release('data-latest')
    assert [c[0] for c in current.calls] == ['api']               # read, nothing written
