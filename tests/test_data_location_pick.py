# -*- coding: utf-8 -*-
"""Choosing a folder for the research data: its checks (desktop/data_location_pick.py; plan
section 3.7), written before the code they test.

The Windows calls (drive type, file system, final path, free space, a write test) sit behind
one seam, ``System``; a stub stands in for it here, so every refusal and warning runs on Linux.
The real calls run in the last group, on Windows only.

In order: the folder a pick means; the refusals (network, FAT, unwritable, nested either way
against the root, every entry's source and the base folder, a link on the path, a letter that
stands for another folder); the warnings (removable, exFAT); what is already there (an older copy,
another data set, a copy being deleted, an unreadable record, entries with no record); and a
move's own needs (room for the data and a margin, paths Windows can hold with the staging names).
"""
from __future__ import annotations

import os
import sys

import pytest

from desktop import data_location_pick as pick
from shared import data_location as dl

GB = 1024 ** 3


class Stub(pick.Other):
    """The seam, answering as the test says; paths as they are on this computer otherwise."""

    def __init__(self, drive=pick.FIXED, fs="NTFS", final=None, free=100 * GB, writable=True,
                 case_insensitive=False):
        self.drive, self.fs, self.final, self.free, self.writable = drive, fs, final, free, writable
        self.case_insensitive = case_insensitive
        self.asked = []

    def drive_type(self, path):
        self.asked.append(("drive_type", path))
        return self.drive

    def file_system(self, path):
        self.asked.append(("file_system", path))
        return self.fs

    def final_path(self, path):
        self.asked.append(("final_path", path))
        return self.final(path) if self.final else super().final_path(path)

    def free_bytes(self, path):
        self.asked.append(("free_bytes", path))
        return self.free

    def can_write(self, folder):
        self.asked.append(("can_write", folder))
        return self.writable


class Place:
    """A data set at the default root (the base folder), and a second drive."""

    def __init__(self, tmp_path):
        self.base = tmp_path / "local" / dl.APP_FOLDER
        self.d = tmp_path / "D"
        for folder in (self.base / "Index", self.base / "data" / "pgp_data", self.d):
            folder.mkdir(parents=True)
        (self.base / "Index" / "config.pkl").write_bytes(b"x" * 1000)
        (self.base / "data" / "pgp_data" / "pgp.db").write_bytes(b"x" * 4000)
        self.current = dl.new_marker()
        dl.write_marker(str(self.base), self.current)

    def entries(self, index=None):
        return dl.owned_entries(str(index or self.base / "Index"))

    def check(self, picked, system=None, **kw):
        kw.setdefault("entries", self.entries())
        kw.setdefault("root", str(self.base))
        kw.setdefault("current", self.current)
        return pick.check(str(picked), system=system or Stub(), **kw)


@pytest.fixture
def place(tmp_path, monkeypatch):
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    dl.disable_pointer()
    return Place(tmp_path)


def codes(problems):
    return [p.code for p in problems]


# ----------------------------------------------------------------------- the folder a pick means

def test_a_plain_folder_means_a_genizahsearchpro_folder_inside_it(place):
    assert pick.target_folder(str(place.d)) == str(place.d / dl.APP_FOLDER)


@pytest.mark.parametrize("name", [dl.APP_FOLDER, "genizahsearchpro", "GENIZAHSEARCHPRO"])
def test_a_folder_named_genizahsearchpro_is_itself(place, name):
    assert pick.target_folder(str(place.d / name)) == str(place.d / name)


def test_a_folder_with_a_marker_is_itself(place):
    folder = place.d / "Research"
    folder.mkdir()
    dl.write_marker(str(folder), dl.new_marker())
    assert pick.target_folder(str(folder)) == str(folder)


@pytest.mark.skipif(sys.platform != "win32", reason="drive letters")
def test_a_drive_root_means_a_folder_on_it():
    assert pick.target_folder("D:\\") == "D:\\GenizahSearchPro"


# ----------------------------------------------------------------------- an ordinary folder

def test_an_ordinary_folder_passes_with_nothing_said(place):
    got = place.check(place.d)
    assert got.folder == str(place.d / dl.APP_FOLDER)
    assert got.refused == [] and got.warnings == [] and got.found == pick.EMPTY
    assert got.marker is None and not got.unprotected
    assert got.move_problems() == []


def test_a_folder_that_does_not_exist_yet_is_checked_at_its_nearest_parent(place):
    stub = Stub()
    got = place.check(place.d / "new" / "deeper", system=stub)
    assert got.refused == []
    assert ("can_write", str(place.d)) in stub.asked
    assert not (place.d / "new").exists()                   # a check makes nothing


def test_a_final_path_with_the_long_prefix_and_another_case_is_the_same_folder(place):
    def final(path):
        return "\\\\?\\" + path.upper()
    got = place.check(place.d, system=Stub(final=final, case_insensitive=True))
    assert got.refused == []
    assert pick.same_path("\\\\?\\C:\\Users\\A", "c:\\users\\a", case_insensitive=True)
    assert pick.same_path("\\\\?\\UNC\\srv\\share", "\\\\srv\\share", case_insensitive=True)
    assert not pick.same_path("C:\\Users\\A", "C:\\Users\\B", case_insensitive=True)


# ----------------------------------------------------------------------- refused

def test_a_network_drive_is_refused(place):
    assert "network" in codes(place.check(place.d, system=Stub(drive=pick.REMOTE)).refused)


def test_a_unc_path_is_refused_before_anything_is_asked():
    stub = Stub()
    got = pick.check("\\\\server\\share\\Research", entries=[], root="C:\\x", current=None,
                     system=stub)
    assert codes(got.refused) == ["network"] and stub.asked == []


def test_a_mapped_letter_is_refused(place):
    got = place.check(place.d, system=Stub(final=lambda p: "\\\\?\\UNC\\server\\share\\D"))
    assert "network" in codes(got.refused)


def test_a_substituted_letter_is_refused(place, tmp_path):
    got = place.check(place.d, system=Stub(final=lambda p: str(tmp_path / "elsewhere")))
    assert "redirected" in codes(got.refused)


def test_a_folder_whose_final_path_cannot_be_read_is_refused(place):
    got = place.check(place.d, system=Stub(final=lambda p: None))
    assert "unchecked" in codes(got.refused)


@pytest.mark.parametrize("fs", ["FAT", "FAT32", "fat32"])
def test_fat_drives_are_refused(place, fs):
    assert "fat" in codes(place.check(place.d, system=Stub(fs=fs)).refused)


def test_a_folder_the_program_cannot_write_to_is_refused(place):
    assert "unwritable" in codes(place.check(place.d, system=Stub(writable=False)).refused)


def test_a_file_where_the_folder_would_be_is_refused(place):
    (place.d / dl.APP_FOLDER).write_text("not a folder")
    assert "unwritable" in codes(place.check(place.d).refused)


def test_the_folder_the_data_is_in_now_is_refused(place):
    got = place.check(place.base)
    assert codes(got.refused)[:1] == ["same"]


def test_a_folder_inside_the_data_is_refused(place):
    got = place.check(place.base / "data" / "pgp_data")
    assert "inside" in codes(got.refused)


def test_a_folder_holding_the_data_is_refused(place, tmp_path):
    root = tmp_path / dl.APP_FOLDER / "inner"               # a data folder inside the one picked
    root.mkdir(parents=True)
    got = place.check(tmp_path / dl.APP_FOLDER, root=str(root))
    assert "contains" in codes(got.refused)


def test_a_legacy_index_is_checked_as_a_source_too(place, tmp_path):
    """The legacy ~\\Genizah_Tantivy_Index is outside the root, and is still the data."""
    legacy = tmp_path / "home" / "Genizah_Tantivy_Index"
    legacy.mkdir(parents=True)
    entries = place.entries(index=legacy)
    assert "inside" in codes(place.check(legacy / "sub", entries=entries).refused)
    beside = place.check(tmp_path / "home", entries=entries)  # home\GenizahSearchPro: beside it
    assert beside.refused == []


def test_the_legacy_index_s_own_parent_named_genizahsearchpro_is_refused(place, tmp_path):
    legacy = tmp_path / dl.APP_FOLDER / "Genizah_Tantivy_Index"
    legacy.mkdir(parents=True)
    got = place.check(tmp_path / dl.APP_FOLDER, entries=place.entries(index=legacy))
    assert "contains" in codes(got.refused)


def test_a_folder_inside_the_base_folder_is_refused_when_the_data_is_elsewhere(place, tmp_path):
    root = place.d / dl.APP_FOLDER
    (root / "Index").mkdir(parents=True)
    got = place.check(place.base / "Research", root=str(root),
                      entries=[dl.Entry("Index", str(root / "Index"))])
    assert "base" in codes(got.refused)


def test_the_base_folder_itself_is_accepted_when_the_data_is_elsewhere(place, tmp_path):
    """Moving back to the default folder (before installing an older version, plan section 5)."""
    root = place.d / dl.APP_FOLDER
    (root / "Index").mkdir(parents=True)
    current = dl.new_marker()
    dl.write_marker(str(root), current)
    for name in ("Index", "data"):                         # the old copy's entries, gone
        os.rename(place.base / name, place.base.parent / f"{name}-gone")
    os.remove(dl.marker_path(str(place.base)))
    got = place.check(place.base, root=str(root), current=current,
                      entries=[dl.Entry("Index", str(root / "Index"))])
    assert got.refused == [] and got.folder == str(place.base) and got.found == pick.EMPTY


def test_a_link_on_the_path_is_refused(place, tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    try:
        os.symlink(str(real), str(place.d / "link"), target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("this account cannot make links")
    got = place.check(place.d / "link" / "Research")
    assert "link" in codes(got.refused)


# ----------------------------------------------------------------------- warned

def test_a_removable_drive_is_accepted_with_a_warning(place):
    got = place.check(place.d, system=Stub(drive=pick.REMOVABLE))
    assert got.refused == [] and codes(got.warnings) == ["removable"] and not got.unprotected


def test_exfat_is_accepted_with_a_warning_and_marks_the_folder_unprotected(place):
    got = place.check(place.d, system=Stub(fs="exFAT"))
    assert got.refused == [] and codes(got.warnings) == ["exfat"] and got.unprotected


# ----------------------------------------------------------------------- already there

def test_an_older_copy_of_this_data_is_found_with_its_size(place):
    folder = place.d / dl.APP_FOLDER
    (folder / "Index").mkdir(parents=True)
    (folder / "Index" / "config.pkl").write_bytes(b"y" * 700)
    older = dl.Marker(place.current.dataset_id, dl.new_id(), "2026-11-01T00:00:00+00:00")
    dl.write_marker(str(folder), older)
    got = place.check(place.d)
    assert got.refused == [] and got.found == pick.OLDER_COPY
    assert got.marker == older and got.found_size == 700


def test_another_data_set_is_found(place):
    folder = place.d / dl.APP_FOLDER
    folder.mkdir()
    other = dl.new_marker()
    dl.write_marker(str(folder), other)
    got = place.check(place.d)
    assert got.refused == [] and got.found == pick.OTHER_DATA and got.marker == other


def test_this_very_copy_under_another_path_is_the_folder_the_data_is_in(place):
    folder = place.d / dl.APP_FOLDER
    folder.mkdir()
    dl.write_marker(str(folder), place.current)
    assert codes(place.check(place.d).refused) == ["same"]


def test_a_copy_being_deleted_is_refused(place):
    folder = place.d / dl.APP_FOLDER
    folder.mkdir()
    retiring = dl.Marker(place.current.dataset_id, dl.new_id(), "2026-11-01T00:00:00+00:00", dl.RETIRING)
    dl.write_marker(str(folder), retiring)
    assert "retiring" in codes(place.check(place.d).refused)


def test_an_unreadable_record_is_refused(place):
    folder = place.d / dl.APP_FOLDER
    folder.mkdir()
    (folder / dl.MARKER_FILENAME).write_bytes(b"\xff\xfe not a marker")
    assert "unreadable" in codes(place.check(place.d).refused)


@pytest.mark.parametrize("name", dl.ENTRY_NAMES)
def test_entries_with_no_record_are_refused(place, name):
    (place.d / dl.APP_FOLDER / name).mkdir(parents=True)
    assert "unmarked" in codes(place.check(place.d).refused)


def test_with_no_current_record_any_marker_is_another_data_set(place):
    folder = place.d / dl.APP_FOLDER
    folder.mkdir()
    dl.write_marker(str(folder), dl.Marker(place.current.dataset_id, dl.new_id(), "2026-11-01T00:00:00+00:00"))
    assert place.check(place.d, current=None).found == pick.OTHER_DATA


# ----------------------------------------------------------------------- a move's own needs

def test_a_move_needs_the_data_and_a_margin(place):
    got = place.check(place.d, system=Stub(free=100 * GB))
    assert got.need == 5000 + pick.MOVE_MARGIN and got.free == 100 * GB
    assert got.move_problems() == []


def test_a_move_without_room_is_refused_also_on_the_same_drive(place):
    got = place.check(place.d, system=Stub(free=5000 + pick.MOVE_MARGIN - 1))
    assert codes(got.move_problems()) == ["room"]
    assert got.refused == []                              # the folder itself is fine


def test_deleting_an_older_copy_first_counts_its_room(place):
    folder = place.d / dl.APP_FOLDER
    (folder / "data").mkdir(parents=True)
    (folder / "data" / "old.db").write_bytes(b"z" * 3000)
    dl.write_marker(str(folder), dl.Marker(place.current.dataset_id, dl.new_id(), "2026-11-01T00:00:00+00:00"))
    got = place.check(place.d, system=Stub(free=5000 + pick.MOVE_MARGIN - 1))
    assert codes(got.move_problems()) == ["room"]
    assert got.move_problems(delete_found=True) == []


def test_unknown_free_space_does_not_refuse(place):
    assert place.check(place.d, system=Stub(free=None)).move_problems() == []


def test_paths_too_long_with_the_staging_names_are_refused(place):
    deep = place.base / "Index" / ("x" * 20) / ("y" * 20)
    deep.mkdir(parents=True)
    (deep / "segment.bin").write_bytes(b"1")
    m = pick.measure(place.entries())
    assert m.longest_file == len(os.path.join("Index", "x" * 20, "y" * 20, "segment.bin"))
    assert m.longest_folder == len(os.path.join("Index", "x" * 20, "y" * 20))
    assert m.bytes == 5001
    # Staged, a file is <target>\Index.moving-<move_id>\xxx\yyy\segment.bin.
    stage = len(dl.STAGING_SUFFIX) + dl.MOVE_ID_LENGTH
    longest_target = min(pick.MAX_FILE_PATH - 1 - m.longest_file - stage,
                         pick.MAX_FOLDER_PATH - 1 - m.longest_folder - stage)
    picked_len = longest_target - 1 - len(dl.APP_FOLDER)
    fits = place.d / ("a" * (picked_len - len(str(place.d)) - 1))
    assert len(pick.target_folder(str(fits))) == longest_target
    assert "length" not in codes(place.check(fits).move_problems())
    longer = place.d / ("a" * (picked_len - len(str(place.d))))
    assert "length" in codes(place.check(longer).move_problems())


def test_a_folder_path_is_held_to_the_shorter_limit(place):
    m = pick.Measure(bytes=0, longest_file=0, longest_folder=10)
    extra = len(dl.STAGING_SUFFIX) + dl.MOVE_ID_LENGTH + 1     # the separator before the entry
    assert pick.too_long("x" * (pick.MAX_FOLDER_PATH - 10 - extra), m) is False
    assert pick.too_long("x" * (pick.MAX_FOLDER_PATH - 10 - extra + 1), m) is True


def test_lengths_are_counted_as_windows_counts_them(place):
    """A character beyond the BMP (an emoji) is two UTF-16 units in a Windows path."""
    assert pick.path_units("abc") == 3
    assert pick.path_units("a\U0001F600") == 3
    m = pick.Measure(bytes=0, longest_file=0, longest_folder=10)
    extra = len(dl.STAGING_SUFFIX) + dl.MOVE_ID_LENGTH + 1
    room = pick.MAX_FOLDER_PATH - 10 - extra
    assert pick.too_long("x" * (room - 2) + "\U0001F600", m) is False
    assert pick.too_long("x" * (room - 1) + "\U0001F600", m) is True     # len() says it fits
    name = "\U0001F600" + "e" * 40 + ".bin"           # the longest file here
    (place.base / "Index" / name).write_bytes(b"1")
    measured = pick.measure(place.entries())
    assert measured.longest_file == len(os.path.join("Index", name)) + 1


def test_measure_lists_no_link(place, tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    try:
        os.symlink(str(outside), str(place.base / "Index" / "link"), target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("this account cannot make links")
    # Longer than the 100 below if the link were followed, and short enough for Windows without
    # long paths (260 characters with the temporary folder's own path).
    (outside / ("z" * 120)).mkdir()
    m = pick.measure(place.entries())
    assert m.longest_folder < 100 and m.bytes == 5000


# ----------------------------------------------------------------------- the words

def test_each_problem_names_the_folder_in_english(place):
    got = place.check(place.d, system=Stub(drive=pick.REMOTE, fs="FAT32", writable=False))
    assert codes(got.refused) == ["network", "fat", "unwritable"]
    for problem in got.refused:
        assert problem.text and str(place.d) in problem.text


@pytest.mark.gui
def test_the_margin_is_the_downloads_own():
    """The index's margin and a database's (desktop/first_run_data.py::disk_problem)."""
    from desktop import data_update, index_download
    assert pick.MOVE_MARGIN == index_download.DISK_MARGIN + data_update.DISK_MARGIN_BYTES


# ----------------------------------------------------------------------- the real calls

@pytest.mark.skipif(sys.platform != "win32", reason="Windows calls")
def test_on_windows_the_system_drive_is_a_fixed_ntfs_drive_that_can_be_written(tmp_path):
    real = pick.system()
    assert isinstance(real, pick.Windows)
    assert real.drive_type(str(tmp_path)) == pick.FIXED
    assert real.file_system(str(tmp_path)).upper() in ("NTFS", "REFS")
    assert real.can_write(str(tmp_path))
    assert real.free_bytes(str(tmp_path)) > 0
    final = real.final_path(str(tmp_path))
    assert pick.same_path(final, str(tmp_path), case_insensitive=True)


def test_a_folder_that_refuses_files_is_answered_after_one_try(tmp_path, monkeypatch):
    """C:\\ refuses files to a user who is not running as administrator. tempfile.mkstemp then tried
    again on Windows, up to 2**31 names, and the check's window ("Checking the folder...") stayed for
    good (the installed program, 2026-12-08). One try, nothing left behind, and no mkstemp."""
    import tempfile

    def no_mkstemp(*args, **kwargs):
        raise AssertionError("tempfile.mkstemp retries a refused name on Windows")

    monkeypatch.setattr(tempfile, "mkstemp", no_mkstemp)
    tries = []
    real_open = os.open

    def refuse(path, *args, **kwargs):
        if os.fspath(path).startswith(str(tmp_path)):
            tries.append(path)
            raise PermissionError(13, "Access is denied", path)
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(os, "open", refuse)
    assert pick.System().can_write(str(tmp_path)) is False
    assert len(tries) == 1
    monkeypatch.undo()
    assert os.listdir(tmp_path) == []
    assert pick.System().can_write(str(tmp_path)) is True       # and a folder that takes files passes
    assert os.listdir(tmp_path) == []


@pytest.mark.skipif(sys.platform != "win32", reason="Windows calls")
def test_on_windows_the_root_of_c_is_answered_at_once():
    """The check on C:\\ itself, as the installed program ran it: it ends in seconds, and says no to a
    user who is not running as administrator (C:\\ takes folders from them, not files)."""
    import ctypes
    import threading
    answer = []
    worker = threading.Thread(target=lambda: answer.append(pick.Windows().can_write("C:\\")), daemon=True)
    worker.start()
    worker.join(20)
    assert answer, "the write test on C:\\ did not end"
    if not ctypes.windll.shell32.IsUserAnAdmin():
        assert answer == [False]


@pytest.mark.skipif(sys.platform != "win32", reason="Windows calls")
def test_on_windows_an_ordinary_new_folder_passes(tmp_path, monkeypatch):
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    (tmp_path / "local" / dl.APP_FOLDER / "Index").mkdir(parents=True)
    got = pick.check(str(tmp_path / "D"), entries=dl.owned_entries(str(tmp_path / "local" / dl.APP_FOLDER / "Index")),
                     root=str(tmp_path / "local" / dl.APP_FOLDER), current=None)
    assert got.refused == []


# --------------------------------------------------------------------------- the fixed drives (board 9)

def test_a_computer_that_is_not_windows_names_no_fixed_drives():
    assert pick.Other().fixed_drives() == []


@pytest.mark.skipif(sys.platform != "win32", reason="drive letters")
def test_the_fixed_drives_are_drive_roots_and_include_the_system_drive():
    drives = pick.Windows().fixed_drives()
    assert all(len(d) == 3 and d.endswith(":\\") for d in drives)
    assert (os.environ.get("SystemDrive", "C:") + "\\").casefold() in [d.casefold() for d in drives]
