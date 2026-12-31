# -*- coding: utf-8 -*-
"""
Download Page - Dicta Genizah Search

The desktop application: where to get it, why, what it needs and how it installs. In the site's
information-page look (``web/components/info_page.py``): the download in the top block, then
three short sections. It was a pile of cards around a purple disc, in no other page's style.
"""

from nicegui import ui
from web.translations import tr
from web.components.info_page import info_h2, info_hero, info_list, info_page, info_steps

#: The latest program release: the Releases page's newest entries can be the data releases
#: (offline-<n>, index-<version>), which hold no installer.
RELEASES_URL = 'https://github.com/gershuni/GenizahSearch/releases/latest'


def create_download_page():
    """Create the Download page."""

    with info_page('download-page'):
        hero = info_hero(tr('Get Dicta Genizah Search Pro'),
                         tr('The desktop app for Windows: the same Genizah, searched on your own computer.'))
        with hero:
            with ui.element('div').classes('gs-info-actions'):
                # A link: opened by the browser, not by a round trip to the server.
                # The icon is Material's `window` (four panes). `windows` is no icon name: the
                # font drew `window` and an empty `s`, twice the icon's width, so the panes sat
                # half an icon to the left of their place -- on the label in Hebrew.
                download_btn = ui.button(
                    tr('Download for Windows'),
                    icon='window',
                ).props('size=lg color=primary unelevated no-caps').classes('px-6')
                download_btn.props['href'] = RELEASES_URL
                download_btn.props['target'] = '_blank'
                download_btn.props['rel'] = 'noopener'
                ui.label('Windows 10 / 11').classes('gs-info-sub')

        info_h2(tr('Why use the desktop app?'))
        info_list([
            ('o_wifi_off', tr('No internet required after setup')),
            ('o_speed', tr('Fast local search')),
            ('o_folder_open', tr('Search your own files too (My Library)')),
            ('o_tune', tr('More search options and filters')),
            ('o_sync', tr('Community updates synced regularly')),
            ('o_lock', tr('Private - data stays on your computer')),
            ('o_update', tr('Regular updates via built-in updater')),
        ])

        info_h2(tr('System Requirements'))
        info_list([
            ('o_desktop_windows', tr('Windows 10 or Windows 11')),
            ('o_memory', tr('8 GB RAM minimum')),
            ('o_storage', tr('Up to about 28 GB for the indexes and research data, on any drive; you choose which parts')),
        ], one_column=True)

        info_h2(tr('Installation Steps'))
        info_steps([
            tr('Download from GitHub Releases'),
            tr('Follow the installation prompts'),
            tr('On first start, choose the indexes and research data to download, ready to use, and the drive they are kept on'),
        ])
        ui.label(tr('No internet on that computer? Install the offline data pack from the Releases page.')).classes(
            'gs-info-intro').style('margin-top: 14px;')
