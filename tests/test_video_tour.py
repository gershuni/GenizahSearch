# -*- coding: utf-8 -*-
"""The video tour's data (web/video_tour.py) and the pages that offer it."""

from pathlib import Path

import pytest

from web import video_tour

REPO = Path(__file__).resolve().parent.parent


def test_chapters_start_at_zero_run_in_order_and_end_inside_the_video():
    seconds = [chapter.seconds for chapter in video_tour.CHAPTERS]
    assert seconds[0] == 0
    assert seconds == sorted(set(seconds))
    assert seconds[-1] < video_tour.LENGTH_SECONDS
    assert len(video_tour.CHAPTERS) == 8


def test_every_chapter_has_a_title_in_both_languages():
    for chapter in video_tour.CHAPTERS:
        assert video_tour.chapter_title(chapter, 'en').strip()
        assert video_tour.chapter_title(chapter, 'he').strip()
        assert any('֐' <= ch <= '׿' for ch in video_tour.chapter_title(chapter, 'he'))


@pytest.mark.parametrize('key', sorted(video_tour._WORDS))
def test_every_word_exists_in_both_languages(key):
    assert video_tour.words(key, 'en').strip()
    assert video_tour.words(key, 'he').strip()
    assert video_tour.words(key, 'he') != video_tour.words(key, 'en')


def test_the_help_center_sentence_contains_its_link_text():
    # The Start page links the words "Help Center" inside the sentence.
    for lang in ('en', 'he'):
        assert video_tour.words('help_center', lang) in video_tour.words('not_a_guide', lang)


@pytest.mark.parametrize('seconds, shown', [(0, '0:00'), (284, '4:44'), (662, '11:02'), (1316, '21:56')])
def test_clock_shows_minutes_and_seconds(seconds, shown):
    assert video_tour.clock(seconds) == shown


def test_watch_url_opens_the_video_at_the_chapter_on_youtube():
    assert video_tour.watch_url() == 'https://www.youtube.com/watch?v=v0pohWTAHCQ'
    assert video_tour.watch_url(284) == 'https://www.youtube.com/watch?v=v0pohWTAHCQ&t=284s'


def test_nothing_from_youtube_is_embedded():
    # The site links to the video; it does not load YouTube's player.
    for path in ('web/video_tour.py', 'web/pages/start.py', 'web/pages/home.py', 'web/pages/help.py'):
        source = (REPO / path).read_text(encoding='utf-8')
        assert 'youtube.com/embed' not in source
        assert 'youtube-nocookie' not in source


def test_home_and_help_link_to_the_tour_on_the_start_page():
    assert video_tour.TOUR_PATH == f'/start#{video_tour.TOUR_ANCHOR}'
    home = (REPO / 'web/pages/home.py').read_text(encoding='utf-8')
    help_page = (REPO / 'web/pages/help.py').read_text(encoding='utf-8')
    assert 'ui.link(target=video_tour.TOUR_PATH)' in home
    assert "'action_id': 'home_video_tour'" in home
    assert "video_tour.TOUR_PATH, 'smart_display', mark='help-video-tour'" in help_page
    start = (REPO / 'web/pages/start.py').read_text(encoding='utf-8')
    assert 'f"id={video_tour.TOUR_ANCHOR}"' in start
