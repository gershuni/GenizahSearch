# -*- coding: utf-8 -*-
"""What Browse by Identification and the filters' chips read ahead when the program starts.

``CatalogWarmup`` reads the catalogue's domains and lists first, which the tab opens with. In
Hebrew it then reads the value labels the criteria's chips show, so that a chip never reads them on
the UI thread (``desktop/dialogs_filter.py::criteria_chip_texts``). The labels take many seconds and
wait until the first list of manuscripts can be read: beside libraries.csv they made that list take
more than twice as long.
"""
from __future__ import annotations

import logging
import time

from PyQt6.QtCore import QThread

from shared.catalog_criteria import CRITERIA

logger = logging.getLogger("genizah." + __name__)


def warm_criteria_labels(fjms):
    """Read every list criterion's value labels into the service's cache, on a worker thread."""
    for criterion in CRITERIA:
        if criterion.kind == 'list':
            try:
                fjms.criterion_value_labels(criterion.key)
            except Exception as e:  # a chip then shows the English value
                logger.debug("criteria labels for %s not read: %s", criterion.key, e)


class CatalogWarmup(QThread):
    """*manager* returns the MetadataManager, None until the start-up has made it; *labels*: read
    the Hebrew labels too."""

    MOST_WAIT_S = 60
    STEP_MS = 100

    def __init__(self, fjms, parent, manager, labels):
        super().__init__(parent)
        self._fjms, self._manager, self._labels = fjms, manager, labels
        self.tree_ready = False      # the domain tree's part is done; the labels take seconds more

    def run(self):
        try:
            self._fjms.pre_warm_caches()
        except Exception as e:
            logger.debug("the catalogue's lists were not read ahead: %s", e)
        self.tree_ready = True
        if self._labels and self._wait_for_the_list():
            warm_criteria_labels(self._fjms)

    def _wait_for_the_list(self):
        """Wait for what a list is read from; after MOST_WAIT_S the labels are read all the same.
        False when the program is closing."""
        end = time.monotonic() + self.MOST_WAIT_S
        while time.monotonic() < end and not self.isInterruptionRequested():
            manager = self._manager()
            if getattr(manager, '_csv_bank_loaded', False):
                try:
                    manager.corpus_sys_ids()
                    self._fjms.catalogued_ids()
                except Exception as e:
                    logger.debug("the labels do not wait for the list: %s", e)
                break
            self.msleep(self.STEP_MS)
        return not self.isInterruptionRequested()
