# -*- coding: utf-8 -*-
"""The discovery_responses migration is SQL the app never runs, so nothing else would
notice if it drifted from the website's code.

It must run in one transaction; make public_user_id the author's id only for a signed
reply; keep user_id out of every grant anon and authenticated can read (revoking first,
so no table-level SELECT survives); let a signed-in user insert only as themselves; give
nobody UPDATE or DELETE through the API; and agree with the client on the columns it
reads and the longest reply it accepts. A fresh project built from supabase_setup.sql
must be told to run it.
"""
import re
from pathlib import Path

import web.supabase_client as supabase_client

ROOT = Path(__file__).resolve().parent.parent
MIGRATION = ROOT / "migrations" / "create_discovery_responses_table.sql"
SETUP = ROOT / "supabase_setup.sql"


def _statements(sql: str) -> list:
    """Top-level statements, comments stripped, lower case; a $$ ... $$ body stays whole."""
    body = re.sub(r"--[^\n]*", "", sql)
    parts, in_body, current = [], False, []
    for token in re.split(r"(\$\$|;)", body):
        if token == "$$":
            in_body = not in_body
            current.append(token)
        elif token == ";" and not in_body:
            text = "".join(current).strip()
            if text:
                parts.append(re.sub(r"\s+", " ", text).lower())
            current = []
        else:
            current.append(token)
    tail = "".join(current).strip()
    if tail:
        parts.append(re.sub(r"\s+", " ", tail).lower())
    return parts


STATEMENTS = _statements(MIGRATION.read_text(encoding="utf-8"))


def _grants(privilege: str, role: str) -> list:
    return [s for s in STATEMENTS
            if s.startswith(f"grant {privilege}") and "discovery_responses" in s
            and re.search(rf"\bto\b.*\b{role}\b", s)]


def _columns(grant: str) -> set:
    match = re.search(r"\(([^)]*)\)", grant)
    return {c.strip() for c in match.group(1).split(",")} if match else set()


def test_everything_runs_in_one_transaction():
    assert STATEMENTS[0] == "begin", STATEMENTS[0]
    assert STATEMENTS.count("begin") == 1 and STATEMENTS.count("commit") == 1
    after = STATEMENTS[STATEMENTS.index("commit") + 1:]
    assert after == ["notify pgrst, 'reload schema'"], after


def test_public_user_id_is_the_author_only_for_a_signed_reply():
    [create] = [s for s in STATEMENTS if s.startswith("create table if not exists public.discovery_responses")]
    assert "is_anonymous boolean not null default false" in create
    assert ("public_user_id uuid generated always as "
            "(case when is_anonymous is false then user_id end) stored") in create
    assert "user_id uuid references auth.users(id) on delete set null" in create
    assert "references public.discoveries(id) on delete cascade" in create


def test_an_existing_table_must_generate_public_user_id_the_same_way():
    # The grants make public_user_id readable by everyone; on a table made by hand it
    # could be an ordinary column holding user_id. The check compares it with a
    # reference column built from the same definition as the table, before any grant.
    [check] = [s for s in STATEMENTS if s.startswith("do $$")]
    assert STATEMENTS.index(check) == 1, "the check must run before the table, policies and grants"
    [create] = [s for s in STATEMENTS if s.startswith("create table if not exists public.discovery_responses")]
    generated = ("public_user_id uuid generated always as "
                 "(case when is_anonymous is false then user_id end) stored")
    assert generated in create and generated in check
    assert check.count("a.attgenerated = 's'") == 2
    assert "'public.discovery_responses'::regclass" in check
    assert "if expected is null or actual is distinct from expected then raise exception" in check


def test_revoke_comes_before_every_grant_to_the_api_roles():
    [revoke] = [i for i, s in enumerate(STATEMENTS)
                if s.startswith("revoke all on table public.discovery_responses from ")]
    roles = {r.strip() for r in STATEMENTS[revoke].split(" from ", 1)[1].split(",")}
    # PUBLIC too: every role inherits what PUBLIC holds. A table-level REVOKE also
    # removes column privileges, so an earlier SELECT (user_id) does not survive it.
    assert roles == {"public", "anon", "authenticated"}, roles
    grants = [i for i, s in enumerate(STATEMENTS) if s.startswith("grant ")]
    assert grants and min(grants) > revoke
    assert not [s for s in STATEMENTS if s.startswith("grant ") and re.search(r"\bto\b.*\bpublic\b", s)]


def test_the_api_roles_read_exactly_the_columns_the_client_asks_for():
    client_columns = {c.strip() for c in supabase_client.DISCOVERY_RESPONSE_COLUMNS.split(",")}
    assert "user_id" not in client_columns
    for role in ("anon", "authenticated"):
        [grant] = _grants("select", role)
        assert _columns(grant) == client_columns, (role, grant)


def test_no_table_level_read_and_no_edit_for_the_api_roles():
    for role in ("anon", "authenticated"):
        for statement in _grants("", role):
            if " on sequence " in statement:
                continue   # the id sequence, which an insert needs
            assert "(" in statement.split(" on ")[0], f"table-level grant to {role}: {statement}"
            assert not re.match(r"grant (all|update|delete)", statement), statement


def test_a_signed_in_user_inserts_only_the_columns_the_client_sends():
    [grant] = _grants("insert", "authenticated")
    assert _columns(grant) == {"discovery_id", "user_id", "content", "is_anonymous"}
    assert _grants("insert", "anon") == []


def test_row_level_security_is_on_and_a_reply_is_posted_as_oneself():
    assert "alter table public.discovery_responses enable row level security" in STATEMENTS
    [insert_policy] = [s for s in STATEMENTS if s.startswith("create policy") and " for insert " in s]
    assert " to authenticated " in insert_policy
    assert "auth.uid() = user_id" in insert_policy
    assert "from public.discoveries d" in insert_policy
    [select_policy] = [s for s in STATEMENTS if s.startswith("create policy") and " for select " in s]
    assert "from public.discoveries d" in select_policy
    assert not [s for s in STATEMENTS if s.startswith("create policy") and (" for update " in s or " for delete " in s)]


def test_the_longest_reply_matches_the_reply_box_and_binds_an_existing_table():
    # Added on every run, not in the table definition, so a table made by hand gets
    # it too; before any grant lets a signed-in user insert.
    table = "alter table public.discovery_responses "
    not_null = STATEMENTS.index(table + "alter column content set not null")
    drop = STATEMENTS.index(table + "drop constraint if exists discovery_responses_content_check")
    [add] = [i for i, s in enumerate(STATEMENTS)
             if s.startswith(table + "add constraint discovery_responses_content_check check (")]
    assert (f"char_length(content) between 1 and {supabase_client.DISCOVERY_RESPONSE_MAX_CHARS} "
            "and content ~ '\\s')") in STATEMENTS[add]
    # STATEMENTS is lower-cased; the case matters here (\S is "not whitespace", \s the
    # opposite), and btrim() would trim only spaces, letting tabs and line breaks through.
    assert "and content ~ '\\S');" in MIGRATION.read_text(encoding="utf-8")
    [create] = [i for i, s in enumerate(STATEMENTS)
                if s.startswith("create table if not exists public.discovery_responses")]
    grants = [i for i, s in enumerate(STATEMENTS) if s.startswith("grant ")]
    assert create < not_null < drop < add < min(grants)


def test_a_fresh_project_is_told_to_run_it():
    assert "migrations/create_discovery_responses_table.sql" in SETUP.read_text(encoding="utf-8")
