-- Migration: discovery_responses -- replies to community discoveries
-- Run this in the Supabase SQL Editor (the complete file; it is one transaction).
-- The website shows the replies and the reply box only once this table answers; before
-- that it hides both, so the code may be deployed before or after this file is run.
-- Date: 2026-12-01
--
-- The website has read and written discovery_responses since the discoveries page was
-- built, but no tracked file ever created the table, and production has none (42P01,
-- 2026-10-21). This file creates it.
--
-- Anonymous replies stay anonymous in the database API, not only on the page:
--   * public_user_id is a generated column: the author's id, or NULL when the reply is
--     anonymous. Readers get that column, never user_id.
--   * anon and authenticated get column-level SELECT that leaves user_id out, and no
--     table-level SELECT (a table-level grant would include user_id). REVOKE ALL first,
--     in case the project still applies default privileges to new tables. It names
--     PUBLIC as well, since every role inherits what PUBLIC holds. A table-level REVOKE
--     also takes away every column privilege on the table, so a SELECT (user_id) granted
--     by hand earlier does not survive it.
--   * a reply cannot be edited through the API (no UPDATE grant), so is_anonymous cannot
--     be switched off afterwards.
--   * the website inserts with returning=minimal, because the inserting role cannot read
--     user_id back.
--   * an author deletes their own reply, signed or anonymous, through two functions that
--     read user_id as their owner and answer only about the caller's own replies:
--     my_discovery_response_ids (which replies on a discovery are mine, so the page can
--     offer to delete them) and delete_my_discovery_response. The table itself gets no
--     DELETE grant. Removing someone else's reply is done in the SQL editor.
--
-- Who may read and write:
--   SELECT  anyone, for a reply whose discovery they can see (the policy asks the
--           discoveries table, so its own RLS -- hidden discoveries -- applies).
--   INSERT  a signed-in user, as themselves, on a discovery they can see; 1-5000
--           characters, at least one of them not whitespace (`content ~ '\S'`: btrim
--           would remove only spaces, so a reply of tabs or line breaks would pass).
--   DELETE  a signed-in user, their own reply only, through delete_my_discovery_response.
--
-- Account deletion: user_id is ON DELETE SET NULL, like discoveries and comments, so
-- the reply stays without an author.
--
-- Safe to run more than once: the table is created only if missing; if it exists, the
-- file first checks it has every column the website reads, with public_user_id generated
-- as below, and aborts if not (a table made by hand earlier may differ). The length check
-- on content is added on every run. Policies are dropped and recreated, grants restated.
--
-- Rollback:
--   drop function if exists public.delete_my_discovery_response(bigint);
--   drop function if exists public.my_discovery_response_ids(integer);
--   drop table if exists public.discovery_responses;
--   notify pgrst, 'reload schema';

begin;

-- 0) A table of this name made by hand must match, or nothing is changed: every column
--    the website reads, and public_user_id generated exactly as below. The grants make
--    public_user_id readable by everyone, so an ordinary column of that name, or one
--    generated differently, could expose anonymous authors. Its expression is compared
--    with a reference column built the same way here, so the check does not depend on
--    how Postgres prints an expression.
do $$
declare
  missing text;
  expected text;
  actual text;
begin
  if exists (
    select 1 from information_schema.tables
    where table_schema = 'public' and table_name = 'discovery_responses'
  ) then
    select string_agg(c, ', ') into missing
    from unnest(array['id', 'discovery_id', 'user_id', 'public_user_id', 'content',
                      'is_anonymous', 'created_at']) as c
    where not exists (
      select 1 from information_schema.columns ic
      where ic.table_schema = 'public' and ic.table_name = 'discovery_responses'
        and ic.column_name = c
    );
    if missing is not null then
      raise exception 'discovery_responses already exists without columns: % -- inspect it before running this file', missing;
    end if;

    create temp table discovery_responses_reference (
      user_id uuid,
      is_anonymous boolean not null default false,
      public_user_id uuid generated always as
        (case when is_anonymous is false then user_id end) stored
    ) on commit drop;
    select pg_get_expr(d.adbin, d.adrelid) into expected
      from pg_attrdef d
      join pg_attribute a on a.attrelid = d.adrelid and a.attnum = d.adnum
     where d.adrelid = 'pg_temp.discovery_responses_reference'::regclass
       and a.attname = 'public_user_id' and a.attgenerated = 's';
    select pg_get_expr(d.adbin, d.adrelid) into actual
      from pg_attrdef d
      join pg_attribute a on a.attrelid = d.adrelid and a.attnum = d.adnum
     where d.adrelid = 'public.discovery_responses'::regclass
       and a.attname = 'public_user_id' and a.attgenerated = 's';
    drop table discovery_responses_reference;
    if expected is null or actual is distinct from expected then
      raise exception 'discovery_responses.public_user_id is not generated as % (found: %) -- inspect it before running this file',
        expected, coalesce(actual, 'not a generated column');
    end if;
  end if;
end $$;

-- 1) The table
create table if not exists public.discovery_responses (
  id bigserial primary key,
  discovery_id integer not null references public.discoveries(id) on delete cascade,
  user_id uuid references auth.users(id) on delete set null,
  content text not null,
  is_anonymous boolean not null default false,
  public_user_id uuid generated always as
    (case when is_anonymous is false then user_id end) stored,
  created_at timestamptz not null default now()
);

create index if not exists idx_discovery_responses_discovery_id
  on public.discovery_responses (discovery_id, created_at);

-- The reply's length, stated on every run rather than in the table definition, so a
-- table made by hand gets it too. Adding it checks the rows already there: one that
-- breaks it stops the file.
alter table public.discovery_responses alter column content set not null;
alter table public.discovery_responses drop constraint if exists discovery_responses_content_check;
alter table public.discovery_responses add constraint discovery_responses_content_check
  check (char_length(content) between 1 and 5000 and content ~ '\S');

comment on table public.discovery_responses is
  'Replies to community discoveries. Read public_user_id, never user_id: it is NULL for an anonymous reply.';
comment on column public.discovery_responses.user_id is
  'The author. Not readable through the API (column grants), so an anonymous reply cannot be traced.';
comment on column public.discovery_responses.public_user_id is
  'The author''s id when the reply is signed, NULL when it is anonymous. Generated from user_id and is_anonymous.';

-- 2) Row level security
alter table public.discovery_responses enable row level security;

drop policy if exists "Replies to visible discoveries are public" on public.discovery_responses;
create policy "Replies to visible discoveries are public"
  on public.discovery_responses for select
  using (exists (
    select 1 from public.discoveries d where d.id = discovery_responses.discovery_id
  ));

drop policy if exists "Users can reply as themselves" on public.discovery_responses;
create policy "Users can reply as themselves"
  on public.discovery_responses for insert to authenticated
  with check (
    auth.uid() = user_id
    and exists (
      select 1 from public.discoveries d where d.id = discovery_responses.discovery_id
    )
  );

-- 3) Data API grants (CLAUDE.md, convention 6). Column lists, not the table: see above.
revoke all on table public.discovery_responses from public, anon, authenticated;

grant select (id, discovery_id, public_user_id, content, is_anonymous, created_at)
  on public.discovery_responses to anon, authenticated;
grant insert (discovery_id, user_id, content, is_anonymous)
  on public.discovery_responses to authenticated;
grant all on table public.discovery_responses to service_role;
grant usage, select on sequence public.discovery_responses_id_seq to authenticated, service_role;

-- 4) An author's own replies. Both functions run as their owner (whoever runs this
--    file, who owns the table), so they can read user_id; each answers only for
--    auth.uid(), which is NULL outside a signed-in request.

-- Which of the replies to a discovery are the caller's, anonymous ones included. The
-- page needs it because readers get public_user_id, NULL for an anonymous reply.
create or replace function public.my_discovery_response_ids(p_discovery_id integer)
returns table (id bigint)
language sql
stable
security definer
set search_path = ''
as $$
  select r.id
    from public.discovery_responses r
   where r.discovery_id = p_discovery_id
     and r.user_id = auth.uid();
$$;

-- Deletes the caller's own reply. True when it did; false when the reply is not theirs
-- or no longer there. No signed-in user: SQLSTATE 42501.
create or replace function public.delete_my_discovery_response(p_response_id bigint)
returns boolean
language plpgsql
volatile
security definer
set search_path = ''
as $$
declare
  v_count integer := 0;
begin
  if auth.uid() is null then
    raise exception 'sign in to delete a reply' using errcode = '42501';
  end if;
  delete from public.discovery_responses r
   where r.id = p_response_id
     and r.user_id = auth.uid();
  get diagnostics v_count = row_count;
  return v_count = 1;
end;
$$;

-- Functions are executable by PUBLIC by default, and Supabase's default privileges also
-- grant anon and authenticated: take all three away, then let signed-in callers in.
revoke all on function public.my_discovery_response_ids(integer) from public, anon, authenticated;
revoke all on function public.delete_my_discovery_response(bigint) from public, anon, authenticated;
grant execute on function public.my_discovery_response_ids(integer) to authenticated;
grant execute on function public.delete_my_discovery_response(bigint) to authenticated;

commit;

-- Make the API see the new table now instead of at its next schema reload.
notify pgrst, 'reload schema';

-- Verify (run after the migration).
--
-- 1. The columns. Must list seven rows, public_user_id with is_generated ALWAYS:
--
--   select column_name, data_type, is_generated from information_schema.columns
--    where table_schema = 'public' and table_name = 'discovery_responses' order by 1;
--
-- 2. The grants. anon and authenticated must have SELECT on six columns and NOT on
--    user_id; authenticated must have INSERT on four columns; PUBLIC must have nothing;
--    none may have a table-level SELECT in the second query:
--
--   select grantee, privilege_type, column_name from information_schema.column_privileges
--    where table_schema = 'public' and table_name = 'discovery_responses'
--      and grantee in ('anon', 'authenticated', 'PUBLIC') order by 1, 2, 3;
--
--   select grantee, privilege_type from information_schema.role_table_grants
--    where table_schema = 'public' and table_name = 'discovery_responses'
--      and grantee in ('anon', 'authenticated', 'PUBLIC') order by 1, 2;
--
-- 3. The functions. In the SQL editor (no signed-in user there),
--      select public.delete_my_discovery_response(0);
--    must FAIL with "sign in to delete a reply", and
--      select grantee, routine_name from information_schema.routine_privileges
--       where routine_schema = 'public'
--         and routine_name in ('my_discovery_response_ids', 'delete_my_discovery_response')
--         and grantee in ('anon', 'authenticated', 'PUBLIC') order by 1, 2;
--    must list only authenticated, once for each function.
--
-- 4. On the website, open a discovery: the reply box appears for a signed-in user. Post
--    one signed reply and one anonymous reply; the anonymous one shows "Anonymous", and
--    select public_user_id from public.discovery_responses order by id desc limit 1;
--    returns NULL for it. Both replies show a delete button to their author and to no
--    one else; deleting one removes it.
