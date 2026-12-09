# -*- coding: utf-8 -*-
"""shared/data_location.py: the pointer, the marker, the state and who can change a folder.

The pointer names a data folder the user chose. Only a process that enables it reads it, and it
reads it once; the marker says which copy of which data set a folder holds; ``inspect`` decides
whether the program may open the data, reading only text and access lists. The Windows calls
are replaced here, except in the tests marked for Windows, which run the real ones.
"""
from __future__ import annotations

import os
import sys

import pytest

from shared import data_location as dl


@pytest.fixture(autouse=True)
def _base(tmp_path, monkeypatch):
    """A base folder of our own, and the pointer off again after every test."""
    local = tmp_path / "local"
    local.mkdir()
    monkeypatch.setenv("LOCALAPPDATA", str(local))
    dl.disable_pointer()
    yield local / dl.APP_FOLDER
    dl.disable_pointer()


def _pointer(root, **kw):
    return dl.Pointer(root=str(root), dataset_id=kw.get("dataset_id", dl.new_id()),
                      copy_id=kw.get("copy_id", dl.new_id()),
                      unprotected=kw.get("unprotected", False))


def _data_set(folder, pointer=None, state=dl.ACTIVE):
    """A folder that holds a copy: its marker, matching ``pointer`` when given."""
    os.makedirs(folder, exist_ok=True)
    marker = dl.Marker(dataset_id=pointer.dataset_id if pointer else dl.new_id(),
                       copy_id=pointer.copy_id if pointer else dl.new_id(),
                       created="2026-12-08T06:00:00+00:00", state=state)
    dl.write_marker(str(folder), marker)
    return marker


@pytest.fixture
def safe(monkeypatch):
    """Every folder passes the access check (the check itself is tested below)."""
    monkeypatch.setattr(dl, "access_problem", lambda path: None)


# ----------------------------------------------------------------------------- the pointer file

def test_no_pointer_file_is_none(_base):
    assert dl.read_pointer() is None


def test_the_pointer_is_written_as_key_value_text_and_read_back(_base, tmp_path):
    pointer = _pointer(tmp_path / "D" / dl.APP_FOLDER, unprotected=True)
    dl.write_pointer(pointer)
    raw = (_base / dl.POINTER_FILENAME).read_bytes()
    assert raw.startswith(b"\xef\xbb\xbf")                      # UTF-8 with a byte-order mark
    text = raw.decode("utf-8-sig")
    assert text.splitlines() == ["format=1", f"root={pointer.root}",
                                 f"dataset_id={pointer.dataset_id}", f"copy_id={pointer.copy_id}",
                                 "unprotected=1"]
    assert dl.read_pointer() == pointer


def test_a_root_with_hebrew_in_it_reads_back(_base, tmp_path):
    pointer = _pointer(tmp_path / "נתונים" / dl.APP_FOLDER)
    dl.write_pointer(pointer)
    assert dl.read_pointer() == pointer


def test_an_interrupted_pointer_write_leaves_the_old_pointer_whole(_base, tmp_path, monkeypatch):
    old = _pointer(tmp_path / "D")
    dl.write_pointer(old)

    def fail(*_a, **_k):
        raise OSError("the disk went away")

    monkeypatch.setattr(dl.os, "replace", fail)
    with pytest.raises(OSError):
        dl.write_pointer(_pointer(tmp_path / "E"))
    assert dl.read_pointer() == old
    assert sorted(os.listdir(_base)) == [dl.POINTER_FILENAME]  # no temporary file left


@pytest.mark.parametrize("content, why", [
    (b"", "format is missing"),
    (b"format=1\r\nroot=/x\r\n", "dataset_id is missing"),
    (b"garbage", "not key=value"),
    (b"format=2\nroot=/x\ndataset_id=a\ncopy_id=b\n", "format '2'"),
    (b"\xff\xfe\x00junk", "not UTF-8"),
])
def test_a_pointer_that_cannot_be_read_is_broken_never_none(_base, content, why):
    _base.mkdir(parents=True)
    (_base / dl.POINTER_FILENAME).write_bytes(content)
    read = dl.read_pointer()
    assert isinstance(read, dl.PointerBroken) and why in read.reason


def test_a_pointer_with_a_bad_field_is_broken(_base, tmp_path):
    _base.mkdir(parents=True)
    good = dict(format="1", root=str(tmp_path), dataset_id=dl.new_id(), copy_id=dl.new_id())
    cases = [
        dict(good, root="relative\\folder"),
        dict(good, dataset_id="not-an-id"),
        dict(good, copy_id=dl.new_id().upper()),
        dict(good, unprotected="yes"),
    ]
    for fields in cases:
        (_base / dl.POINTER_FILENAME).write_text(
            "\n".join(f"{k}={v}" for k, v in fields.items()), encoding="utf-8")
        assert isinstance(dl.read_pointer(), dl.PointerBroken), fields
    twice = "\n".join(f"{k}={v}" for k, v in good.items()) + f"\ncopy_id={dl.new_id()}"
    (_base / dl.POINTER_FILENAME).write_text(twice, encoding="utf-8")
    assert "twice" in dl.read_pointer().reason


def test_an_oversized_pointer_is_broken_not_read_in_part(_base, tmp_path):
    _base.mkdir(parents=True)
    fields = f"format=1\nroot={tmp_path}\ndataset_id={dl.new_id()}\ncopy_id={dl.new_id()}\n"
    (_base / dl.POINTER_FILENAME).write_text(fields + "x=" + "y" * 70000, encoding="utf-8")
    assert isinstance(dl.read_pointer(), dl.PointerBroken)


def test_write_pointer_refuses_a_relative_root_or_made_up_ids(_base):
    with pytest.raises(ValueError):
        dl.write_pointer(dl.Pointer("D:relative", dl.new_id(), dl.new_id()))
    with pytest.raises(ValueError):
        dl.write_pointer(dl.Pointer(os.path.abspath("x"), "1", dl.new_id()))
    assert not (_base / dl.POINTER_FILENAME).exists()


# ----------------------------------------------------------------- the pointer decides the root

def _paths():
    return dict(root=dl.root(), index=dl.index_dir(), home=dl.data_dir(),
                relative=dl.data_dir(without_localappdata=dl.RELATIVE),
                none=dl.data_dir(without_localappdata=dl.NONE), cache=dl.cache_dir("puzzle"),
                joins=dl.joins_dir(), floor=dl.update_floor_path())


@pytest.mark.parametrize("localappdata", ["set", "unset"])
def test_a_pointer_that_is_not_enabled_changes_no_path(_base, tmp_path, monkeypatch, localappdata):
    if localappdata == "unset":
        monkeypatch.delenv("LOCALAPPDATA")
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        monkeypatch.setenv("USERPROFILE", str(tmp_path / "home"))
    before = _paths()
    dl.write_pointer(_pointer(tmp_path / "D" / dl.APP_FOLDER))
    assert dl.read_pointer() is not None
    assert _paths() == before
    assert dl.state() == dl.OK


@pytest.mark.parametrize("localappdata", ["set", "unset"])
def test_an_enabled_pointer_moves_every_path_under_its_root(_base, tmp_path, monkeypatch, localappdata):
    if localappdata == "unset":
        monkeypatch.delenv("LOCALAPPDATA")
        monkeypatch.setenv("HOME", str(tmp_path / "home"))
        monkeypatch.setenv("USERPROFILE", str(tmp_path / "home"))
    base = dl.base_dir()
    chosen = str(tmp_path / "D" / dl.APP_FOLDER)
    dl.write_pointer(_pointer(chosen))
    dl.enable_pointer()
    assert _paths() == dict(
        root=chosen, index=os.path.join(chosen, "Index"), home=os.path.join(chosen, "data"),
        relative=os.path.join(chosen, "data"), none=os.path.join(chosen, "data"),
        cache=os.path.join(chosen, "cache", "puzzle"), joins=os.path.join(chosen, "joins_data"),
        floor=os.path.join(base, dl.UPDATE_FLOOR_FILENAME))      # the floor stays at the base


def test_enabled_with_no_pointer_file_is_the_base_folder(_base):
    before = _paths()
    dl.enable_pointer()
    assert dl.pointer_enabled() and dl.active_pointer() is None
    assert _paths() == before
    assert dl.state() == dl.OK


def test_the_pointer_is_read_once_per_process(_base, tmp_path):
    first = str(tmp_path / "D" / dl.APP_FOLDER)
    dl.write_pointer(_pointer(first))
    dl.enable_pointer()
    assert not dl.pointer_changed()
    dl.write_pointer(_pointer(tmp_path / "E" / dl.APP_FOLDER))   # another copy changes it
    assert dl.root() == first
    assert dl.pointer_changed()
    os.remove(dl.pointer_path())
    assert dl.root() == first and dl.pointer_changed()


def test_the_location_changed_when_the_pointer_or_the_journal_did(_base, tmp_path):
    """The start gate restarts when another copy changed either since this process read them."""
    dl.write_pointer(_pointer(tmp_path / "D" / dl.APP_FOLDER))
    assert not dl.location_changed(), "not enabled: nothing to compare"
    dl.enable_pointer()
    assert not dl.location_changed()
    with open(dl.journal_path(), "w", encoding="utf-8") as f:
        f.write("{}")
    assert dl.location_changed() and not dl.pointer_changed()
    dl.enable_pointer()                       # a new process, started with the journal there
    assert not dl.location_changed()
    os.remove(dl.journal_path())
    assert dl.location_changed()
    dl.enable_pointer()
    dl.write_pointer(_pointer(tmp_path / "E" / dl.APP_FOLDER))
    assert dl.location_changed()


def test_the_data_lock_sits_beside_the_entries(_base, tmp_path):
    assert dl.data_lock_path() == os.path.join(str(_base), dl.DATA_LOCK_FILENAME)
    root = str(tmp_path / "D" / dl.APP_FOLDER)
    dl.write_pointer(_pointer(root))
    dl.enable_pointer()
    assert dl.data_lock_path() == os.path.join(root, dl.DATA_LOCK_FILENAME)
    assert dl.data_lock_path(str(tmp_path / "E")) == os.path.join(str(tmp_path / "E"), dl.DATA_LOCK_FILENAME)
    assert dl.DATA_LOCK_FILENAME not in [e.name for e in dl.owned_entries(dl.index_dir())]


def test_disable_pointer_goes_back_to_the_base_folder(_base, tmp_path):
    dl.write_pointer(_pointer(tmp_path / "D"))
    dl.enable_pointer()
    dl.disable_pointer()
    assert dl.root() == dl.base_dir()
    assert dl.pointer_as_read() is None and not dl.pointer_changed()


def test_a_broken_pointer_never_silently_becomes_the_base_folder_s_data(_base):
    _base.mkdir(parents=True)
    (_base / dl.POINTER_FILENAME).write_text("garbage", encoding="utf-8")
    dl.enable_pointer()
    status = dl.inspect()
    assert status.state == dl.BROKEN and dl.POINTER_FILENAME in status.reason


def test_owned_entries_follow_the_pointer(_base, tmp_path):
    chosen = tmp_path / "D" / dl.APP_FOLDER
    for name in ("Index", "data", os.path.join("cache", "puzzle"), "joins_data"):
        (chosen / name).mkdir(parents=True)
    (_base / "data").mkdir(parents=True)                        # left on the base: not ours now
    dl.write_pointer(_pointer(chosen))
    dl.enable_pointer()
    entries = dl.owned_entries(str(chosen / "Index"))
    assert [(e.name, e.source) for e in entries] == [
        ("Index", str(chosen / "Index")), ("data", str(chosen / "data")),
        (os.path.join("cache", "puzzle"), str(chosen / "cache" / "puzzle")),
        ("joins_data", str(chosen / "joins_data"))]


# ------------------------------------------------------------------------------------ the state

def test_not_enabled_is_ok_whatever_is_on_disk(_base, tmp_path):
    _base.mkdir(parents=True)
    (_base / dl.POINTER_FILENAME).write_text("garbage", encoding="utf-8")
    (_base / dl.JOURNAL_FILENAME).write_text("{}", encoding="utf-8")
    assert dl.state() == dl.OK


def test_the_journal_means_a_pending_move(_base, tmp_path):
    dl.write_pointer(_pointer(tmp_path / "D"))
    (_base / dl.JOURNAL_FILENAME).write_text("{}", encoding="utf-8")
    dl.enable_pointer()
    assert dl.state() == dl.PENDING_MOVE


def test_a_pending_move_from_the_base_folder_too(_base):
    _base.mkdir(parents=True)
    (_base / dl.JOURNAL_FILENAME).write_text("{}", encoding="utf-8")
    dl.enable_pointer()
    assert dl.state() == dl.PENDING_MOVE


def _journal(_base, pointer, **changes):
    """A move journal (desktop/data_move.py's format) whose new copy is ``pointer``'s."""
    import json
    fields = {"format": 1, "move_id": dl.new_id(), "dataset_id": pointer.dataset_id,
              "from_root": str(_base), "from_copy_id": dl.new_id(), "new_copy_id": pointer.copy_id,
              "to": pointer.root, "to_serial": 1, "entries": [], "delete_source": True,
              "step": "deleting"}
    fields.update(changes)
    _base.mkdir(parents=True, exist_ok=True)
    (_base / dl.JOURNAL_FILENAME).write_text(json.dumps(fields), encoding="utf-8")


def test_after_the_switch_the_journal_does_not_keep_the_new_copy_closed(_base, tmp_path, safe):
    """The pointer names the move's new copy: only the old copy is left to delete, and the
    program opens the new one (the start gate deletes the old copy before it goes on)."""
    pointer = _pointer(tmp_path / "D" / dl.APP_FOLDER)
    _data_set(pointer.root, pointer)
    dl.write_pointer(pointer)
    _journal(_base, pointer)
    dl.enable_pointer()
    assert dl.state() == dl.OK
    assert dl.journal_switched(pointer) is True


def test_after_the_switch_the_new_copy_is_still_checked(_base, tmp_path, safe):
    pointer = _pointer(tmp_path / "D" / dl.APP_FOLDER)
    dl.write_pointer(pointer)
    _journal(_base, pointer)
    dl.enable_pointer()
    assert dl.state() == dl.MISSING             # the drive is not connected: as with no journal


@pytest.mark.parametrize("change", ["new_copy_id", "dataset_id", "to", "broken"])
def test_before_the_switch_or_unreadable_the_journal_is_a_pending_move(_base, tmp_path, safe, change):
    pointer = _pointer(tmp_path / "D" / dl.APP_FOLDER)
    _data_set(pointer.root, pointer)
    dl.write_pointer(pointer)
    if change == "broken":
        _base.mkdir(parents=True, exist_ok=True)
        (_base / dl.JOURNAL_FILENAME).write_text('{"step": ', encoding="utf-8")
    else:
        _journal(_base, pointer, **{change: dl.new_id() if change != "to" else str(tmp_path / "E")})
    dl.enable_pointer()
    assert dl.state() == dl.PENDING_MOVE
    assert dl.journal_switched(pointer) is False


def test_a_root_that_is_not_there_is_missing(_base, tmp_path, safe):
    dl.write_pointer(_pointer(tmp_path / "no-such-drive" / dl.APP_FOLDER))
    dl.enable_pointer()
    assert dl.state() == dl.MISSING


def test_a_root_without_a_marker_is_missing_and_nothing_in_it_is_read(_base, tmp_path, safe):
    root = tmp_path / "D" / dl.APP_FOLDER
    (root / "Index").mkdir(parents=True)
    (root / "Index" / "lang.pkl").write_bytes(b"not to be read")
    dl.write_pointer(_pointer(root))
    dl.enable_pointer()
    assert dl.inspect().reason == "the folder has no marker"


def test_a_root_with_an_unreadable_marker_is_missing(_base, tmp_path, safe):
    root = tmp_path / "D"
    root.mkdir()
    (root / dl.MARKER_FILENAME).write_text("format=1\ndataset_id=x\n", encoding="utf-8")
    dl.write_pointer(_pointer(root))
    dl.enable_pointer()
    assert dl.state() == dl.MISSING


def test_the_copy_the_pointer_names_is_ok(_base, tmp_path, safe):
    pointer = _pointer(tmp_path / "D")
    marker = _data_set(tmp_path / "D", pointer)
    dl.write_pointer(pointer)
    dl.enable_pointer()
    status = dl.inspect()
    assert (status.state, status.pointer, status.marker) == (dl.OK, pointer, marker)


def test_an_older_copy_of_the_same_data_set_is_stale(_base, tmp_path, safe):
    pointer = _pointer(tmp_path / "D")
    _data_set(tmp_path / "D", dl.Pointer(pointer.root, pointer.dataset_id, dl.new_id()))
    dl.write_pointer(pointer)
    dl.enable_pointer()
    assert dl.state() == dl.STALE


def test_another_data_set_is_other(_base, tmp_path, safe):
    pointer = _pointer(tmp_path / "D")
    _data_set(tmp_path / "D")
    dl.write_pointer(pointer)
    dl.enable_pointer()
    assert dl.inspect().reason == "another data set"


def test_a_copy_being_deleted_is_never_offered_as_ok(_base, tmp_path, safe):
    pointer = _pointer(tmp_path / "D")
    _data_set(tmp_path / "D", pointer, state=dl.RETIRING)
    dl.write_pointer(pointer)
    dl.enable_pointer()
    status = dl.inspect()
    assert (status.state, status.reason) == (dl.OTHER, "a copy being deleted")


def test_a_root_others_can_change_is_unsafe(_base, tmp_path, monkeypatch):
    pointer = _pointer(tmp_path / "D")
    _data_set(tmp_path / "D", pointer)
    dl.write_pointer(pointer)
    monkeypatch.setattr(dl, "access_problem", lambda path: "Users can write to it")
    dl.enable_pointer()
    status = dl.inspect()
    assert (status.state, status.reason) == (dl.UNSAFE, "Users can write to it")


def test_an_unprotected_drive_the_user_accepted_is_not_checked(_base, tmp_path, monkeypatch):
    pointer = _pointer(tmp_path / "D", unprotected=True)
    _data_set(tmp_path / "D", pointer)
    dl.write_pointer(pointer)
    monkeypatch.setattr(dl, "access_problem", lambda path: pytest.fail("checked"))
    dl.enable_pointer()
    assert dl.state() == dl.OK


def test_the_marker_round_trips_and_refuses_made_up_ids(tmp_path):
    marker = dl.new_marker()
    dl.write_marker(str(tmp_path), marker)
    assert dl.read_marker(str(tmp_path)) == marker
    again = dl.new_marker(marker.dataset_id)
    assert again.dataset_id == marker.dataset_id and again.copy_id != marker.copy_id
    with pytest.raises(ValueError):
        dl.write_marker(str(tmp_path), dl.Marker("1", dl.new_id(), "today"))
    with pytest.raises(ValueError):
        dl.write_marker(str(tmp_path), dl.Marker(dl.new_id(), dl.new_id(), "today", "gone"))


# ------------------------------------------------------------------- who can change a folder

ME = "S-1-5-21-1-2-3-1001"
OTHER_USER = "S-1-5-21-1-2-3-1002"
USERS = "S-1-5-32-545"
TRUSTED = [ME, dl.SYSTEM_SID, dl.ADMINISTRATORS_SID]
FULL = 0x001F01FF
READ_EXECUTE = 0x001200A9
ALLOW, DENY = 0x0, 0x1


def _security(*aces, owner=ME):
    return dl.Security(owner=owner, dacl=list(aces))


def test_the_default_folder_s_inherited_list_passes():
    """%LOCALAPPDATA%'s own: inherited, unprotected, naming the user, SYSTEM and Administrators
    (R3-13); with the inherit-only CREATOR OWNER entry beside them."""
    security = _security(
        dl.Ace(ALLOW, dl.INHERITED_ACE | 0x3, FULL, ME),
        dl.Ace(ALLOW, dl.INHERITED_ACE | 0x3, FULL, dl.SYSTEM_SID),
        dl.Ace(ALLOW, dl.INHERITED_ACE | 0x3, FULL, dl.ADMINISTRATORS_SID),
        dl.Ace(ALLOW, dl.INHERITED_ACE | dl.INHERIT_ONLY_ACE | 0x3, FULL, "S-1-3-0"))
    assert dl.rule_problem(security, TRUSTED) is None


def test_others_may_read_but_not_change():
    assert dl.rule_problem(_security(dl.Ace(ALLOW, 0, FULL, ME),
                                     dl.Ace(ALLOW, 0, READ_EXECUTE, USERS)), TRUSTED) is None


@pytest.mark.parametrize("ace, why", [
    (dl.Ace(ALLOW, 0, 0x0002, OTHER_USER), f"an access entry lets {OTHER_USER}"),      # write
    (dl.Ace(ALLOW, dl.INHERITED_ACE, 0x0004, USERS), f"an inherited access entry lets {USERS}"),
    (dl.Ace(ALLOW, 0, 0x00010000, USERS), USERS),                                      # delete
    (dl.Ace(ALLOW, 0, 0x00040000, USERS), USERS),                                      # change permissions
    (dl.Ace(ALLOW, 0, 0x00080000, USERS), USERS),                                      # take ownership
    (dl.Ace(ALLOW, 0, 0x40000000, USERS), USERS),                                      # GENERIC_WRITE
    (dl.Ace(ALLOW, 0, 0x10000000, USERS), USERS),                                      # GENERIC_ALL
    (dl.Ace(0x5, 0, 0, ""), "cannot be checked"),                                      # an object entry
])
def test_an_entry_that_lets_another_account_change_it_fails(ace, why):
    problem = dl.rule_problem(_security(dl.Ace(ALLOW, 0, FULL, ME), ace), TRUSTED)
    assert problem and why in problem


def test_deny_and_inherit_only_entries_are_passed_over():
    security = _security(dl.Ace(ALLOW, 0, FULL, ME),
                         dl.Ace(DENY, 0, FULL, USERS),
                         dl.Ace(ALLOW, dl.INHERIT_ONLY_ACE | 0x3, FULL, USERS))
    assert dl.rule_problem(security, TRUSTED) is None


def test_another_owner_or_a_null_list_fails():
    assert "owned by" in dl.rule_problem(_security(owner=OTHER_USER), TRUSTED)
    assert "no access list" in dl.rule_problem(dl.Security(owner=ME, dacl=None), TRUSTED)
    assert dl.rule_problem(_security(owner=dl.ADMINISTRATORS_SID), TRUSTED) is None


@pytest.mark.skipif(sys.platform == "win32", reason="the POSIX check")
def test_off_windows_a_folder_others_can_write_fails(tmp_path):
    folder = tmp_path / "shared"
    folder.mkdir()
    folder.chmod(0o777)
    assert "other accounts" in dl.access_problem(str(folder))
    dl.make_private(str(folder))
    assert dl.access_problem(str(folder)) is None
    assert "cannot be checked" in dl.access_problem(str(tmp_path / "gone"))


# ------------------------------------------------------------------------------- adoption walk

def _tree(root):
    for name in ("Index", "data", os.path.join("cache", "puzzle"), "joins_data"):
        (root / name).mkdir(parents=True)
    (root / "Index" / "config.pkl").write_bytes(b"x")
    (root / "data" / "pgp_data").mkdir()
    (root / "data" / "pgp_data" / "pgp.db").write_bytes(b"x")
    (root / "notes").mkdir()                                     # not an entry: not walked
    return root


def test_a_clean_folder_may_be_adopted_and_every_entry_is_checked(tmp_path):
    root = _tree(tmp_path / "D")
    checked = []
    assert dl.adoption_problems(str(root), check=lambda p: checked.append(p)) == []
    rel = {os.path.relpath(p, root) for p in checked}
    assert {".", os.path.join("Index", "config.pkl"),
            os.path.join("data", "pgp_data", "pgp.db"), "joins_data"} <= rel
    assert "notes" not in rel


def test_a_child_others_can_change_refuses_the_folder(tmp_path):
    root = _tree(tmp_path / "D")
    bad = str(root / "Index" / "config.pkl")
    problems = dl.adoption_problems(str(root), check=lambda p: "Users can write" if p == bad else None)
    assert problems == [f"{bad}: Users can write"]


@pytest.mark.skipif(not hasattr(os, "symlink") or sys.platform == "win32",
                    reason="a POSIX symlink stands for a junction")
def test_a_link_inside_an_entry_or_above_the_folder_refuses_it(tmp_path):
    root = _tree(tmp_path / "D")
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "secret.pkl").write_bytes(b"x")
    os.symlink(elsewhere, root / "data" / "linked")
    checked = []
    problems = dl.adoption_problems(str(root), check=lambda p: checked.append(p))
    assert problems == [f"{root / 'data' / 'linked'}: a junction or link"]
    assert not any("secret" in p for p in checked)               # never walked through
    os.symlink(root, tmp_path / "via-link")
    assert dl.adoption_problems(str(tmp_path / "via-link"), check=lambda p: None) == [
        f"{tmp_path / 'via-link'}: a junction or link"]


@pytest.mark.skipif(not hasattr(os, "symlink") or sys.platform == "win32",
                    reason="a POSIX symlink stands for a junction")
def test_a_link_between_the_folder_and_an_entry_refuses_it(tmp_path):
    root = tmp_path / "D"
    root.mkdir()
    elsewhere = tmp_path / "elsewhere"
    (elsewhere / "puzzle").mkdir(parents=True)
    (elsewhere / "puzzle" / "secret.png").write_bytes(b"x")
    os.symlink(elsewhere, root / "cache")                        # cache\puzzle is reached through it
    checked = []
    problems = dl.adoption_problems(str(root), check=lambda p: checked.append(p))
    assert problems == [f"{root / 'cache'}: a junction or link"]
    assert not any("secret" in p or "puzzle" in p for p in checked)


def test_the_folder_between_the_folder_and_an_entry_is_checked(tmp_path):
    root = _tree(tmp_path / "D")
    bad = str(root / "cache")
    problems = dl.adoption_problems(str(root), check=lambda p: "Users can write" if p == bad else None)
    assert problems == [f"{bad}: Users can write"]
    checked = []
    dl.adoption_problems(str(root), check=lambda p: checked.append(p))
    assert checked.count(bad) == 1                               # once, not once per entry under it


def test_the_walk_stops_at_its_limit(tmp_path):
    root = _tree(tmp_path / "D")
    assert len(dl.adoption_problems(str(root), limit=2, check=lambda p: "no")) == 2


# ----------------------------------------------------------------------- the real Windows calls

windows_only = pytest.mark.skipif(sys.platform != "win32", reason="the Windows security calls")


@windows_only
def test_on_windows_a_folder_in_the_user_s_profile_passes_the_rule(tmp_path):
    """A folder that inherits a profile folder's default list (the user, SYSTEM, Administrators)
    passes. The profile is made here (make_private): the machine's temp folder may also be
    open to other accounts (a sandbox's), which the rule rightly refuses."""
    assert dl._win32_user_sid().startswith("S-1-5-")
    profile = tmp_path / "profile"
    profile.mkdir()
    dl.make_private(str(profile))
    folder = profile / "AppData" / "Local"
    folder.mkdir(parents=True)
    assert any(ace.flags & dl.INHERITED_ACE for ace in dl._win32_security(str(folder)).dacl)
    assert dl.access_problem(str(folder)) is None


@windows_only
def test_on_windows_a_folder_another_account_can_change_fails_the_rule(tmp_path):
    """The same folder, once an entry inherited from above lets another account change it (as
    a sandbox's grant on the temp folder does): refused, naming that account."""
    import subprocess
    profile = tmp_path / "profile"
    profile.mkdir()
    dl.make_private(str(profile))
    folder = profile / "Local"
    folder.mkdir()
    other = "S-1-5-32-545"   # Users
    subprocess.run(["icacls", str(profile), "/grant", f"*{other}:(OI)(CI)(M)"],
                   check=True, capture_output=True)
    assert dl.access_problem(str(folder)) == f"an inherited access entry lets {other} change it"


@windows_only
def test_on_windows_make_private_gives_a_protected_list_of_the_three_accounts(tmp_path):
    folder = tmp_path / "chosen"
    folder.mkdir()
    dl.make_private(str(folder))
    security = dl._win32_security(str(folder))
    sids = {ace.sid for ace in security.dacl}
    assert sids == {dl._win32_user_sid(), dl.SYSTEM_SID, dl.ADMINISTRATORS_SID}
    assert not any(ace.flags & dl.INHERITED_ACE for ace in security.dacl)
    (folder / "child.txt").write_text("x")
    assert dl.access_problem(str(folder / "child.txt")) is None
