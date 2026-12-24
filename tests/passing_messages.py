# -*- coding: utf-8 -*-
"""A stand-in window's status bar, where a message that passes goes
(``desktop/search_results_line.py::tell``). Not a test file."""


class StatusBar:
    text = None

    def showMessage(self, text, _ms=0):  # noqa: N802 - Qt API
        self.text = text

    def clearMessage(self):  # noqa: N802 - Qt API
        self.text = None


class SaysInPassing:
    """For a stand-in's base: ``passing`` is the last message said, None before one."""

    def statusBar(self):  # noqa: N802 - Qt API
        if '_status_bar' not in self.__dict__:
            self._status_bar = StatusBar()
        return self._status_bar

    @property
    def passing(self):
        return self.statusBar().text
