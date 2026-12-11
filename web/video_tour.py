# -*- coding: utf-8 -*-
"""The site's video tour on YouTube: its address, its chapters and the words that offer it.

The tour is one video, spoken in Hebrew with Hebrew and English subtitles, divided into the
chapters below. The Start page lists the chapters at ``TOUR_PATH``; the home page and the Help
Center link there. Each chapter opens the video on YouTube at its own time: nothing from YouTube
loads on this site.

The chapter times and titles are the ones in the video's YouTube description; when the video
changes, change them here and nowhere else.
"""

from __future__ import annotations

from dataclasses import dataclass

VIDEO_ID = 'v0pohWTAHCQ'
#: The video's length, 24:52; the words that offer it say 25 minutes.
LENGTH_SECONDS = 24 * 60 + 52
#: Where the chapters are listed: the Start page's tour section.
TOUR_ANCHOR = 'tour'
TOUR_PATH = f'/start#{TOUR_ANCHOR}'


@dataclass(frozen=True)
class Chapter:
    seconds: int
    title: dict[str, str]


CHAPTERS: tuple[Chapter, ...] = (
    Chapter(0, {'en': 'Introduction and site tour', 'he': 'היכרות וסיור באתר'}),
    Chapter(284, {'en': 'Search and results', 'he': 'חיפוש ותוצאות'}),
    Chapter(509, {'en': 'Viewing a manuscript', 'he': 'עיון בכתב יד'}),
    Chapter(662, {'en': 'Parallels search', 'he': 'חיפוש מקבילות'}),
    Chapter(737, {'en': 'Variants and Fuzzy search', 'he': 'וריאנטים וחיפוש מקורב'}),
    Chapter(884, {'en': 'Tabular search, more options and filtering',
                  'he': 'חיפוש טבלאי, אפשרויות נוספות וסינון'}),
    Chapter(1116, {'en': 'Identifications, the Joins Lab and the Genizah Atlas',
                   'he': 'זיהויים, מעבדת הצירופים ואטלס הגניזה'}),
    Chapter(1316, {'en': 'Puzzle, community, lists, dictionaries and AI tools',
                   'he': 'פאזל, קהילה, רשימות, מילונים וכלי AI'}),
)

_WORDS = {
    'watch_tour': {'en': 'Watch a video tour (25 min)', 'he': 'סיור מודרך בווידאו (25 דקות)'},
    'heading': {'en': 'A tour of the main features', 'he': 'סיור בתכונות המרכזיות'},
    'facts': {
        'en': 'Video, 25 minutes · Hebrew audio · Hebrew and English subtitles',
        'he': 'סרטון, 25 דקות · בעברית, עם כתוביות בעברית ובאנגלית',
    },
    'not_a_guide': {
        'en': 'This is a tour of the main features, not a complete guide; the Help Center has more.',
        'he': 'זהו סיור בתכונות המרכזיות ולא מדריך מלא; פירוט נוסף במרכז העזרה.',
    },
    'help_center': {'en': 'Help Center', 'he': 'מרכז העזרה'},
    'watch_on_youtube': {'en': 'Watch on YouTube', 'he': 'צפו ביוטיוב'},
    'chapters': {'en': 'Chapters', 'he': 'פרקים'},
    'chapter_aria': {'en': '{title}, from {time}, on YouTube', 'he': '{title}, מ־{time}, ביוטיוב'},
}


def words(key: str, lang: str) -> str:
    """The tour's words in *lang* (Hebrew for 'he', English otherwise)."""
    return _WORDS[key]['he' if lang == 'he' else 'en']


def chapter_title(chapter: Chapter, lang: str) -> str:
    return chapter.title['he' if lang == 'he' else 'en']


def clock(seconds: int) -> str:
    """A chapter's start as the video shows it: ``4:44``, ``21:56``."""
    minutes, rest = divmod(int(seconds), 60)
    return f'{minutes}:{rest:02d}'


def watch_url(seconds: int = 0) -> str:
    """The video on YouTube, playing from *seconds* when it is past the start."""
    url = f'https://www.youtube.com/watch?v={VIDEO_ID}'
    return f'{url}&t={int(seconds)}s' if seconds > 0 else url
