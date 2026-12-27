"""Browse's Save writes Lab Mode's settings at the end of the file: each one it names is a setting."""
import json
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6")


def test_the_settings_saved_with_a_manuscript_are_settings_that_exist():
    from genizah_app import GenizahGUI
    from shared.lab_settings import LabSettings
    window = SimpleNamespace(btn_lab_mode_toggle=SimpleNamespace(isChecked=lambda: True), lab_engine=SimpleNamespace(settings=LabSettings()))
    text = GenizahGUI._get_lab_config_block(window)
    said = json.loads(text.split("[LAB MODE CONFIGURATION]\n")[1].rsplit("\n=", 1)[0])
    assert said["candidate_limit"] == window.lab_engine.settings.candidate_limit
    window.btn_lab_mode_toggle.isChecked = lambda: False
    assert GenizahGUI._get_lab_config_block(window) == ""
