"""web/release_announcement.py: 12.0.0's What's New lines and the 12.1.0, 12.2.0, 12.3.0 and 12.4.0 lines leave by their date,
and the dot's key keeps their suffixes after they leave (a suffix that went with them would light the dot
again for nothing). The menu itself: tests/render_smoke/test_whats_new_banner.py."""

from datetime import timedelta
from unittest.mock import patch

from web import release_announcement as ra


def test_shown_through_its_last_day_and_not_after():
    with patch.object(ra, '_today', return_value=ra.SHOWN_UNTIL):
        assert ra.shown()
    with patch.object(ra, '_today', return_value=ra.SHOWN_UNTIL + timedelta(days=1)):
        assert not ra.shown()


def test_the_12_1_line_is_shown_through_its_last_day_and_not_after():
    with patch.object(ra, '_today', return_value=ra.BAR_SHOWN_UNTIL):
        assert ra.bar_shown()
    with patch.object(ra, '_today', return_value=ra.BAR_SHOWN_UNTIL + timedelta(days=1)):
        assert not ra.bar_shown()


def test_the_12_2_line_is_shown_through_its_last_day_and_not_after():
    with patch.object(ra, '_today', return_value=ra.TOUR_SHOWN_UNTIL):
        assert ra.tour_shown()
    with patch.object(ra, '_today', return_value=ra.TOUR_SHOWN_UNTIL + timedelta(days=1)):
        assert not ra.tour_shown()


def test_the_12_3_line_is_shown_through_its_last_day_and_not_after():
    with patch.object(ra, '_today', return_value=ra.SETTINGS_SHOWN_UNTIL):
        assert ra.settings_shown()
    with patch.object(ra, '_today', return_value=ra.SETTINGS_SHOWN_UNTIL + timedelta(days=1)):
        assert not ra.settings_shown()


def test_the_12_4_line_is_shown_through_its_last_day_and_not_after():
    with patch.object(ra, '_today', return_value=ra.READING_SHOWN_UNTIL):
        assert ra.reading_shown()
    with patch.object(ra, '_today', return_value=ra.READING_SHOWN_UNTIL + timedelta(days=1)):
        assert not ra.reading_shown()


def test_the_suffix_stays_when_the_lines_leave():
    for day in (ra.SHOWN_UNTIL - timedelta(days=30), ra.SHOWN_UNTIL + timedelta(days=365),
                ra.BAR_SHOWN_UNTIL + timedelta(days=365), ra.TOUR_SHOWN_UNTIL + timedelta(days=365),
                ra.SETTINGS_SHOWN_UNTIL + timedelta(days=365),
                ra.READING_SHOWN_UNTIL + timedelta(days=365)):
        with patch.object(ra, '_today', return_value=day):
            assert ra.whats_new_suffix() == (ra.KEY_SUFFIX + ra.BAR_KEY_SUFFIX + ra.TOUR_KEY_SUFFIX
                                             + ra.SETTINGS_KEY_SUFFIX + ra.READING_KEY_SUFFIX)
