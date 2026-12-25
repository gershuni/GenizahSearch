# -*- coding: utf-8 -*-
"""A reader's notices (web/community_notices.py) as they are shown: in the account menu
(web/components/user_menu.py) and on the Community page's "Mine" tab.

``reader_news`` brings them for whoever is signed in; ``notices_html`` draws them, everything a reader
wrote escaped. Styles: ``.cn-*`` in web/static/common.css.
"""
from __future__ import annotations

import asyncio
import logging
from html import escape
from typing import Iterable, Optional

from web import community_notices as notices
from web.auth_state import GlobalAuthState
from web.bounded_io import bounded_io_bound
from web.community_feed import QUESTION
from web.community_notices import ALSO_ANSWERED, ANSWERED, APPROVED, NOT_ACCEPTED, News, Notice
from web.pages.community_parts import byline_html, day, direction, name_html, shelfmark_html
from web.translations import tr

logger = logging.getLogger(__name__)

WAIT_SECONDS = 10
#: Readers who wait for theirs at one time, so that the menu never fills the shared workers.
READS = asyncio.Semaphore(3)
REVIEWERS = ('reviewer', 'editor', 'admin')
_ICONS = {ANSWERED: 'forum', ALSO_ANSWERED: 'forum', APPROVED: 'check_circle', NOT_ACCEPTED: 'info'}


async def reader_news() -> Optional[News]:
    """The news of whoever is signed in; None for a visitor, and when it did not come."""
    user_id = GlobalAuthState.get_user_id()
    if not user_id:
        return None
    ready = notices.kept(user_id)
    if ready is not None:
        return ready
    from web.supabase_client import get_user_client
    try:
        client = get_user_client()      # here, on the loop: in a worker it would be a visitor's
        return await asyncio.wait_for(bounded_io_bound(
            READS, notices.load, user_id, client, GlobalAuthState.get_role() in REVIEWERS), WAIT_SECONDS)
    except Exception as e:
        logger.warning('A reader\'s notices could not be read: %s', str(e) or type(e).__name__)
        return None


def heading(new: Iterable[Notice]) -> str:
    return tr('New for you') if new else tr('Updates')


def headline(notice: Notice) -> str:
    if notice.kind == ANSWERED:
        return tr('Your question was answered') if notice.post.kind == QUESTION else tr('A reply to your post')
    if notice.kind == ALSO_ANSWERED:
        return tr('Another answer in a discussion you joined')
    if notice.kind == APPROVED:
        return (tr('Your correction was approved') if notice.count == 1
                else tr('{n} of your corrections were approved').format(n=notice.count))
    return (tr('Your correction was not accepted') if notice.count == 1
            else tr('{n} of your corrections were not accepted').format(n=notice.count))


def notice_html(notice: Notice, new: bool = False) -> str:
    """One notice, all of it a link."""
    if notice.post:
        about = f'<span class="cn-about" dir="{direction(notice.post.title)}">{escape(notice.post.title)}</span>'
        by = name_html(notice.author)
    else:
        images = ''
        if notice.pages:
            word = tr('image') if len(notice.pages) == 1 else tr('images')
            images = f' {escape(word)} <bdi dir="ltr">{", ".join(map(str, notice.pages))}</bdi>'
        about = f'<span class="cn-about">{shelfmark_html(notice.place, link=False)}{images}</span>'
        if notice.reason:
            about += f'<span class="cn-why" dir="{direction(notice.reason)}">{escape(notice.reason)}</span>'
        by = ''
    mark = f'<span class="cn-new" role="img" aria-label="{escape(tr("New"))}"></span>' if new else ''
    return (f'<a class="cn-row{" is-new" if new else ""}" href="{escape(notice.url)}">'
            f'<i class="q-icon notranslate material-icons cn-icon" aria-hidden="true">{_ICONS[notice.kind]}</i>'
            f'<span class="cn-body"><span class="cn-what">{escape(headline(notice))}{mark}</span>{about}'
            f'{byline_html(by, day(notice.at))}</span></a>')


def notices_html(rows: Iterable[Notice], new: Iterable[Notice] = ()) -> str:
    new = set(map(id, new))
    return ''.join(notice_html(notice, id(notice) in new) for notice in rows)


__all__ = ['REVIEWERS', 'heading', 'headline', 'notice_html', 'notices_html', 'reader_news']
