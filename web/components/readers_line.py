# -*- coding: utf-8 -*-
"""The Community page's posts, where their manuscript is read.

``draw_readers_line(sys_id)`` stands on Browse, under the page's bar, and in the Comments window: the posts
readers wrote about this manuscript (a name for the text, a finding, a question), each a link to the post.
Nothing is drawn for a manuscript without one, and nothing waits for it: the posts come from what the
Community page keeps (``web.community_feed``), read in a worker when it is not there yet.

Writing one starts in the comment window (web/components/comment_dialog.py). Tests: tests/test_readers_line.py.
"""
from __future__ import annotations

import logging
from html import escape
from typing import Optional

from nicegui import ui

from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from web import community_feed as feed
from web.bounded_io import bounded_io_bound
from web.client_guard import client_gone
from web.translations import tr

logger = logging.getLogger(__name__)

#: The posts named on the line; the Community page has the rest.
MOST = 3


def line_html(posts: tuple) -> str:
    """The posts as one line, or as many as they need."""
    from web.pages.community_parts import KIND_WORDS, answers_text, direction, name_html
    out = [f'<span class="cm-soft">{escape(tr("From readers:"))}</span>']
    for post in posts[:MOST]:
        kind = tr('Open question') if post.open_question else tr(KIND_WORDS[post.kind])
        replies = f', {escape(answers_text(post.replies, post.kind == feed.QUESTION))}' if post.replies else ''
        out.append(f'<span class="cm-readers-post"><a href="{post.url}"><bdi dir="{direction(post.title)}">'
                   f'{escape(post.title or kind)}</bdi></a> <span class="cm-soft">({escape(kind)}, '
                   f'{name_html(post.author, post.anonymous)}{replies})</span></span>')
    return f'<div class="cm-readers">{"".join(out)}</div>'


def draw_readers_line(sys_id: Optional[str]) -> None:
    """Draw the line for *sys_id* where it is called; an empty place when no reader wrote about it."""
    if not CORPUS_SYS_ID_RE.fullmatch(str(sys_id or '')):
        return
    line = ui.html('', sanitize=False).classes('w-full').props('data-testid="browse-readers-line"')
    line.set_visibility(False)

    def show(community: Optional[feed.Community]) -> None:
        posts = community.about(sys_id) if community else ()
        if posts:
            line.set_content(line_html(posts))
            line.set_visibility(True)

    kept = feed.kept()
    if kept is not None:
        show(kept)
        return

    async def fetch() -> None:
        from web.pages.community import READS
        try:
            community = await bounded_io_bound(READS, feed.load)
        except Exception as e:                  # Browse is whole without it
            logger.info('the posts about %s could not be read: %s', sys_id, e)
            return
        if not client_gone(line) and not line.is_deleted:
            show(community)
    ui.timer(0, fetch, once=True)


__all__ = ['MOST', 'draw_readers_line', 'line_html']
