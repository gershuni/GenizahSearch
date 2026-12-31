# -*- coding: utf-8 -*-
"""How large a photograph is (``shared/image_scale.py``): each rule on small databases of the sidecars'
own shape, through the two services, and one real page where the sidecars are on this machine."""
from __future__ import annotations

import sqlite3

import pytest

from shared.fjms_service import FjmsService
from shared.image_scale import CUL_NEAR_600, PhotoSize, image_scale_enabled, image_width_mm, page_photo_size, photo_size
from shared.nli_crossref_service import NliCrossrefService

SYS = '990000000010205171'
PAGE = (10.0, 15.0)          # centimetres; 2362 x 3543 px at 600 dpi


class Data:
    """The two sidecars, one photograph at a time. *names* are ``ImageName``'s."""

    def __init__(self, tmp_path):
        self.paths = [str(tmp_path / name) for name in ('nli_crossref.db', 'fjms_enrichment.db')]
        nli, fjms = (sqlite3.connect(path) for path in self.paths)
        nli.execute('CREATE TABLE nli_images (NLI_AlmaId TEXT, FGPImageNumberId TEXT, FGPNumber TEXT, ImageName TEXT, '
                    'ImageSourceName TEXT, Shelfmark TEXT, LibraryAbbrev TEXT)')
        fjms.execute('CREATE TABLE extra_info (FGP TEXT, PixelWidth INTEGER, PixelHeight INTEGER, DpiGrid INTEGER)')
        fjms.execute('CREATE TABLE computed_measurements (FGP TEXT, DisplayDPI INTEGER, Page_Width_cm REAL, '
                     'Page_Height_cm REAL, Flag_DPI_High INTEGER, Flag_DPI_Low INTEGER)')
        self.nli, self.fjms, self.open = nli, fjms, []

    def photo(self, number, name, *, library='CUL', size=(4800, 6000), dpi=600, page=PAGE, flags=(0, 0),
              shelfmark='T-S 1.1', sys_id=SYS, pages=1):
        self.nli.execute('INSERT INTO nli_images VALUES (?,?,?,?,?,?,?)',
                         (sys_id, number, 'C' + number[1:], name, '', shelfmark, library))
        self.fjms.execute('INSERT INTO extra_info VALUES (?,?,?,200)', (f'C{number}', *size))
        for _ in range(pages if dpi else 0):
            self.fjms.execute('INSERT INTO computed_measurements VALUES (?,?,?,?,?,?)', (f'C{number}', dpi, *page, *flags))
        return self

    def services(self):
        self.nli.commit()
        self.fjms.commit()
        nli, fjms = NliCrossrefService(self.paths[0]), FjmsService(self.paths[1], thread_safe=False)
        self.open += [self.nli, self.fjms, nli, fjms]
        return {'nli': nli, 'fjms': fjms}

    def size(self, number):
        return photo_size(number, **self.services())


@pytest.fixture
def data(tmp_path):
    made = Data(tmp_path)
    yield made
    for one in made.open:
        one.close()


def test_the_size_is_the_whole_photographs_at_the_resolution_it_was_measured_at(data):
    # 200 is its DpiGrid, which is not its resolution
    assert data.photo('412345', 'T-S_1.1__L1_S1').size('412345') == PhotoSize(25.4 * 4800 / 602, 25.4 * 6000 / 602)


def test_the_number_that_lost_its_first_digit_is_not_the_photographs(data):
    data.photo('412345', 'T-S_1.1__L1_S1').photo('12345', 'T-S_2.2__L1_S1', dpi=300, shelfmark='T-S 2.2')
    assert data.size('412345').width_mm == pytest.approx(202.5, abs=.1)
    assert data.size('12345').width_mm == pytest.approx(406.4)


@pytest.mark.parametrize('library, dpi, known', [
    ('CUL', 600, True), ('CUL', 588, True), ('CUL', 476, False), ('CUL', 579, False), ('CUL', 624, False),
    ('AIU', 604, True), ('AIU', 453, True), ('AIU', 450, True), ('AIU', 452, False), ('AIU', 182, False),
    ('CUL', 453, False), ('Mosseri', 450, False),                       # 4/3 is AIU's alone
    ('Mosseri', 600, True), ('Budapest, MTA', 298, True), ('Budapest, MTA', 450, False),
    ('Manchester', 600, False),                 # by the ruler in the photograph: tests/test_manchester_scale.py
    ('London, BL', 600, False), ('BL', 600, False), ('Oxford', 600, False), ('', 600, False),
    ('JTS', 600, True), ('JTS', 582, True), ('JTS', 618, True), ('JTS', 309, True),
    ('JTS', 581, False), ('JTS', 619, False), ('JTS', 451, False), ('JTS', 310, False),
])
def test_only_the_libraries_whose_measurements_were_found_reliable(data, library, dpi, known):
    small = (2.0, 3.0)
    assert bool(data.photo('4', 'x__L1_S1', library=library, dpi=dpi, page=small).size('4')) is known


@pytest.mark.parametrize('library, given, really', [
    ('CUL', 584, CUL_NEAR_600), ('CUL', 600, CUL_NEAR_600), ('CUL', 612, CUL_NEAR_600), ('CUL', 300, 300), ('Mosseri', 588, 588)])
def test_cambridges_photographs_near_600_are_all_at_the_one_measured(data, library, given, really):
    assert data.photo('4', 'x__L1_S1', library=library, dpi=given).size('4').width_mm == pytest.approx(25.4 * 4800 / really)


@pytest.mark.parametrize('given, really', [(450, 600), (453, 604), (604, 604)])
def test_aius_resolution_is_four_thirds_of_the_one_given(data, given, really):
    """The steel ruler in the photographs: 15 cm where the resolution given makes it 20."""
    data.photo('4', 'x__L1_S1', library='AIU', size=(5428, 7230), dpi=given)
    data.photo('5', 'x__L1_S2', library='AIU', size=(5428, 7230), dpi=None)
    data.photo('6', 'y__L1_S1', library='AIU', size=(5428, 7230), dpi=given, page=(30.4, 21.6), shelfmark='XI.285')
    assert data.size('4').width_mm == pytest.approx(25.4 * 5428 / really)
    assert data.size('5') == data.size('4'), 'its other side'
    if given != really:
        assert data.size('6') == data.size('4'), 'a page measured on the turned photograph'


@pytest.mark.parametrize('more', [{'flags': (1, 0)}, {'flags': (0, 1)}, {'flags': (None, 0)}, {'dpi': 0}, {'dpi': None},
                                  {'page': (None, 15.0)}, {'size': (0, 6000)}, {'size': (None, None)}])
def test_nothing_from_a_flagged_or_broken_measurement(data, more):
    assert data.photo('4', 'x__L1', **more).size('4') is None


def test_the_measured_page_fits_in_the_photograph(data):
    data.photo('4', 'x__L1', page=(20.9, 15.0))      # 20.32 cm wide: 2.9% over, a measurement's own error
    data.photo('5', 'y__L1', page=(21.0, 15.0))
    data.photo('6', 'z__L1', page=(10.0, 26.2))      # 25.4 cm high
    assert data.size('4')
    assert (data.size('5'), data.size('6')) == (None, None)


def test_every_page_measured_on_a_photograph_counts(data):
    data.photo('4', 'x__L1', pages=2)
    assert data.size('4')
    data.fjms.execute("INSERT INTO computed_measurements VALUES ('C4', 600, 10, 15, 1, 0)")
    assert data.size('4') is None
    data.photo('5', 'y__L1', pages=1)
    data.fjms.execute("INSERT INTO computed_measurements VALUES ('C5', 300, 10, 15, 0, 0)")
    assert data.size('5') is None, 'two resolutions of one photograph'


@pytest.mark.parametrize('library, known', [('CUL', True), ('AIU', True), ('Mosseri', True), ('Manchester', False),
                                            ('Budapest, MTA', False), ('JTS', False)])
def test_an_unmeasured_side_takes_the_other_sides_resolution(data, library, known):
    data.photo('4', 'x__L1_S1', library=library).photo('5', 'x__L1_S2', library=library, size=(5000, 6100), dpi=None)
    size = data.size('5')
    assert (size and round(size.width_mm, 1)) == ({'CUL': 211.0}.get(library, 211.7) if known else None)


@pytest.mark.parametrize('name, more', [
    ('x__L1_S2', {'size': (6100, 6100)}),              # 27% wider: not photographed as the other was
    ('x__L1_S2', {'dpi': 600, 'flags': (1, 0)}),       # measured, and found wrong
    ('x__L1_S2', {'shelfmark': 'T-S 1.2'}),            # another manuscript's
    ('x__L2_S2', {}), ('x__L1_S3', {}), ('x__L1', {}),
])
def test_no_resolution_from_a_photograph_that_is_not_the_other_side(data, name, more):
    data.photo('4', 'x__L1_S1').photo('5', name, **{'dpi': None, **more})
    assert data.size('5') is None


def test_the_other_sides_resolution_passes_the_same_rules(data):
    data.photo('4', 'x__L1_S1', flags=(1, 0)).photo('5', 'x__L1_S2', dpi=None)
    assert data.size('5') is None


def test_a_pages_photograph_is_the_one_at_its_place(data):
    data.photo('4', 'x__L1_S1', size=(4800, 6000)).photo('5', 'x__L1_S2', size=(4900, 6000))
    services = data.services()
    assert [round(image_width_mm(SYS, n, 2, **services), 1) for n in (1, 2)] == [202.5, 206.7]
    assert page_photo_size(SYS, 1, 2, volume_suffix=2, **services) is None, "a later volume's pages are not told apart"
    assert page_photo_size('', 1, **services) is None
    assert page_photo_size('990000000020205171', 1, 1, **services) is None


def test_without_the_sidecars_nothing_is_known(tmp_path):
    none = {'nli': NliCrossrefService(str(tmp_path / 'no.db')), 'fjms': FjmsService(str(tmp_path / 'none.db'))}
    assert photo_size('412345', **none) is None
    assert page_photo_size(SYS, 1, 1, **none) is None


@pytest.mark.parametrize('value, on', [(None, True), ('', True), ('1', True), ('true', True),
                                       ('0', False), ('false', False), ('no', False), (' OFF ', False)])
def test_the_switch_is_on_unless_it_is_turned_off(monkeypatch, value, on):
    if value is None:
        monkeypatch.delenv('IMAGE_SCALE_ENABLED', raising=False)
    else:
        monkeypatch.setenv('IMAGE_SCALE_ENABLED', value)
    assert image_scale_enabled() is on


def test_a_real_page():
    """Cambridge's Add.863.2, page 1r: about 199 mm by 177 mm, and its verso, measured by itself."""
    nli, fjms = NliCrossrefService(), FjmsService()
    if nli._conn is None or fjms._conn is None:
        pytest.skip('the sidecars are not on this machine')
    row = nli._conn.execute("SELECT NLI_AlmaId FROM nli_images WHERE Shelfmark = 'Add.863.2' AND LibraryAbbrev = 'CUL'").fetchone()
    if row is None:
        pytest.skip('the sidecar here has no Add.863.2')
    size = page_photo_size(str(row[0]), 1, 2, nli=nli, fjms=fjms)
    assert size.width_mm == pytest.approx(199, rel=0.01)
    assert size.height_mm == pytest.approx(177, rel=0.01)
