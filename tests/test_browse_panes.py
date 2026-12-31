# -*- coding: utf-8 -*-
"""Which of Browse's panes are in sight, and what a press on the switch does (web/static/js/browse_panes.js)."""
from tests.js_calls import answers

WIDE = {'room': 1200, 'phone': False, 'image': True, 'editing': False}
NARROW = {**WIDE, 'room': 800}
PHONE = {**WIDE, 'room': 360, 'phone': True}
ALL = {'image': True, 'info': True, 'text': True}
USUAL = {**ALL, 'info': False}


def _decide(*cases):
    return answers('browse_panes.js', [('decide', case) for case in cases])


def test_three_panes_where_there_is_room_and_else_info_in_the_images_place():
    assert _decide([ALL, 'image', WIDE], [ALL, 'image', NARROW], [USUAL, 'image', NARROW]) == [
        ['image', 'info', 'text'], ['info', 'text'], ['image', 'text']]


def test_a_phone_shows_one_and_both_the_image_and_the_text_while_editing():
    assert _decide([ALL, 'info', PHONE], [USUAL, 'text', PHONE], [USUAL, 'image', {**PHONE, 'image': False}],
                   [ALL, 'info', {**PHONE, 'editing': True}]) == [['info'], ['text'], ['text'], ['image', 'text']]


def test_one_pane_at_least_is_in_sight():
    none = {'image': False, 'info': False, 'text': False}
    imageless = {**WIDE, 'image': False}
    assert _decide([none, 'image', WIDE], [{**none, 'image': True}, 'image', imageless],
                   [{**none, 'image': True}, 'image', {**WIDE, 'editing': True}]) == [['text'], ['text'], ['image', 'text']]


def test_a_press_shows_what_is_hidden_and_hides_what_is_shown():
    opened, closed, back, last = answers('browse_panes.js', [
        ('press', ['info', USUAL, 'image', NARROW]), ('press', ['info', ALL, 'image', WIDE]),
        ('press', ['image', ALL, 'image', NARROW]),
        ('press', ['text', {'image': False, 'info': False, 'text': True}, 'image', WIDE])])
    assert opened['asked'] == ALL and closed['asked'] == USUAL
    assert back['asked'] == USUAL                 # the image takes its place back from Info
    assert last['asked']['text'] is True          # the last pane does not go


def test_a_phones_press_changes_the_view_alone_and_reads_info_when_it_is_looked_at():
    info, text, hidden = answers('browse_panes.js', [
        ('press', ['info', USUAL, 'image', PHONE]), ('press', ['text', USUAL, 'image', PHONE]),
        ('hide', ['image', USUAL, 'image', PHONE])])
    assert (info['view'], info['asked']['info']) == ('info', True)
    assert (text['view'], text['asked']) == ('text', USUAL)
    assert hidden == {'asked': USUAL, 'view': 'text'}
