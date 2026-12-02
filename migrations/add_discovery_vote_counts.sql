-- Migration: discovery votes -- one vote per person, counted by the database
-- Run this in the Supabase SQL Editor (the complete file; it is one transaction).
-- Date: 2026-12-02
--
-- The vote buttons on the community page did nothing:
--   * the website wrote a column vote_type ('up'/'down') that discovery_votes does not
--     have (it has vote, 1 or -1, which the desktop app writes), so every vote failed;
--   * nothing kept discoveries.upvotes / downvotes, the numbers both apps show. The
--     desktop app recounted and wrote them itself, but only a discovery's author or an
--     admin may update the row, so anyone else's vote was saved and never counted.
--
-- This file makes the database keep the numbers:
--   * after every vote is added, changed or removed (also when an account is deleted and
--     its votes go with it), a trigger on discovery_votes counts that discovery's votes
--     again and writes both numbers. Its function runs as its owner (whoever runs this
--     file), so it may write a row the voter cannot; the privilege guards exempt it
--     (migrations/add_privileged_column_guards.sql: current_user is not anon/authenticated).
--   * a second trigger stops an API client setting the numbers itself: a new discovery
--     starts at 0 / 0, and an update keeps them as they were. Admins included; a count is
--     not a moderation decision.
--   * the numbers of every discovery are recounted from discovery_votes once, at the end.
--     A stored number that disagrees with the votes is replaced.
--
-- Both apps vote through one function, cast_discovery_vote, which reads and changes the
-- caller's vote in a single transaction and returns the vote and the new numbers. The
-- website needs it: until this file runs, a vote there fails with a message.
--
-- And it restates what voting needs, since the live schema has drifted from the repo:
--   * discovery_votes must have id, discovery_id, user_id and vote, and discoveries must
--     have upvotes and downvotes; otherwise nothing is changed.
--   * one vote per person per discovery (a unique constraint, added if missing: duplicate
--     rows already there stop the file, to be looked at by hand), vote 1 or -1, no NULLs.
--   * row level security, every existing policy on discovery_votes replaced: a signed-in
--     user reads, changes and removes only their own votes, and votes only as themselves
--     on a discovery they can see. Nobody else reads who voted; the counts are on the
--     discovery.
--   * Data API grants (CLAUDE.md, convention 6): signed-in users only; an update may
--     change only vote.
--
-- Safe to run more than once.
--
-- Rollback:
--   drop function if exists public.cast_discovery_vote(integer, integer, boolean);
--   drop function if exists public.lock_discovery_for_vote(integer);
--   drop trigger if exists recount_discovery_votes on public.discovery_votes;
--   drop trigger if exists keep_discovery_vote_counts on public.discoveries;
--   drop function if exists public.recount_discovery_votes();
--   drop function if exists public.keep_discovery_vote_counts();

begin;

-- 0) Every column this file and the apps use must exist live, or nothing is changed.
do $$
declare
  missing text;
begin
  select string_agg(format('%s.%s', r.t, r.c), ', ') into missing
  from (values
    ('discovery_votes', 'id'), ('discovery_votes', 'discovery_id'),
    ('discovery_votes', 'user_id'), ('discovery_votes', 'vote'),
    ('discoveries', 'id'), ('discoveries', 'upvotes'), ('discoveries', 'downvotes')
  ) as r(t, c)
  where not exists (
    select 1 from information_schema.columns ic
    where ic.table_schema = 'public' and ic.table_name = r.t and ic.column_name = r.c
  );
  if missing is not null then
    raise exception 'discovery vote migration aborted -- columns not found live: %', missing;
  end if;
end $$;

-- 1) One vote per person per discovery, 1 or -1. Stated on every run, so a table made
--    by hand gets it too; rows that break it stop the file.
alter table public.discovery_votes alter column discovery_id set not null;
alter table public.discovery_votes alter column user_id set not null;
alter table public.discovery_votes alter column vote set not null;
alter table public.discovery_votes drop constraint if exists discovery_votes_vote_check;
alter table public.discovery_votes add constraint discovery_votes_vote_check
  check (vote in (-1, 1));

do $$
begin
  if not exists (
    select 1
      from pg_index i
     where i.indrelid = 'public.discovery_votes'::regclass
       and i.indisunique
       and i.indpred is null
       and i.indnkeyatts = 2
       and (select array_agg(a.attname::text order by a.attname)
              from pg_attribute a
             where a.attrelid = i.indrelid and a.attnum = any (i.indkey))
           = array['discovery_id', 'user_id']
  ) then
    alter table public.discovery_votes
      add constraint discovery_votes_discovery_id_user_id_key unique (discovery_id, user_id);
  end if;
end $$;

-- 2) Row level security. Every policy already there is dropped first: permissive
--    policies combine with OR, so one left over (the repo has had two different sets)
--    would widen these.
alter table public.discovery_votes enable row level security;

do $$
declare
  p record;
begin
  for p in
    select policyname from pg_policies
     where schemaname = 'public' and tablename = 'discovery_votes'
  loop
    execute format('drop policy %I on public.discovery_votes', p.policyname);
  end loop;
end $$;

create policy "Users read their own discovery votes"
  on public.discovery_votes for select to authenticated
  using (auth.uid() = user_id);

create policy "Users vote as themselves on discoveries they can see"
  on public.discovery_votes for insert to authenticated
  with check (
    auth.uid() = user_id
    and exists (
      select 1 from public.discoveries d where d.id = discovery_votes.discovery_id
    )
  );

create policy "Users change their own discovery votes"
  on public.discovery_votes for update to authenticated
  using (auth.uid() = user_id)
  with check (auth.uid() = user_id);

create policy "Users remove their own discovery votes"
  on public.discovery_votes for delete to authenticated
  using (auth.uid() = user_id);

-- 3) Data API grants. Revoke first, so nothing granted earlier (to anon, or an update
--    of discovery_id) survives.
revoke all on table public.discovery_votes from public, anon, authenticated;

grant select, delete on public.discovery_votes to authenticated;
grant insert (discovery_id, user_id, vote) on public.discovery_votes to authenticated;
grant update (vote) on public.discovery_votes to authenticated;
grant all on table public.discovery_votes to service_role;

do $$
declare
  seq text := pg_get_serial_sequence('public.discovery_votes', 'id');
begin
  if seq is not null then
    execute format('grant usage, select on sequence %s to authenticated, service_role', seq);
  end if;
end $$;

-- 4) The counts, kept by the database.

-- Counts one discovery's votes again after a vote is added, changed or removed. The
-- discovery row is locked before the count: a vote committed by someone else while this
-- one waited for the lock is then seen by the count, which starts after it. A vote cast
-- through cast_discovery_vote already holds that lock (it takes the discovery first). A
-- direct write to discovery_votes (the SQL editor, service_role, a desktop build from
-- before this file) locks its vote row first, so it can still deadlock with an author
-- deleting the same discovery at that moment; Postgres then cancels one of the two.
create or replace function public.recount_discovery_votes()
returns trigger
language plpgsql
volatile
security definer
set search_path = ''
as $$
declare
  v_ids integer[] := '{}';
  v_id integer;
begin
  if tg_op in ('INSERT', 'UPDATE') then
    v_ids := v_ids || new.discovery_id;
  end if;
  if tg_op in ('UPDATE', 'DELETE') then
    v_ids := v_ids || old.discovery_id;
  end if;
  for v_id in
    select distinct x from unnest(v_ids) as x where x is not null order by 1
  loop
    perform 1 from public.discoveries d where d.id = v_id for update;
    update public.discoveries d
       set upvotes = c.up,
           downvotes = c.down
      from (select (count(*) filter (where v.vote > 0))::integer as up,
                   (count(*) filter (where v.vote < 0))::integer as down
              from public.discovery_votes v
             where v.discovery_id = v_id) as c
     where d.id = v_id
       and (d.upvotes, d.downvotes) is distinct from (c.up, c.down);
  end loop;
  return null;
end;
$$;

revoke all on function public.recount_discovery_votes() from public, anon, authenticated;

drop trigger if exists recount_discovery_votes on public.discovery_votes;
create trigger recount_discovery_votes
  after insert or update or delete on public.discovery_votes
  for each row execute function public.recount_discovery_votes();

-- An API client cannot set the counts: a new discovery starts at 0 / 0 and an update
-- keeps them. The trigger above, the SQL editor and service_role are not anon or
-- authenticated, so they may.
create or replace function public.keep_discovery_vote_counts()
returns trigger
language plpgsql
set search_path = ''
as $$
begin
  if current_user not in ('anon', 'authenticated') then
    return new;
  end if;
  if tg_op = 'INSERT' then
    new.upvotes := 0;
    new.downvotes := 0;
  else
    new.upvotes := old.upvotes;
    new.downvotes := old.downvotes;
  end if;
  return new;
end;
$$;

revoke all on function public.keep_discovery_vote_counts() from public, anon, authenticated;

drop trigger if exists keep_discovery_vote_counts on public.discoveries;
create trigger keep_discovery_vote_counts
  before insert or update on public.discoveries
  for each row execute function public.keep_discovery_vote_counts();

-- 5) Casting a vote, in one call and one transaction, so two tabs or both apps
--    voting at once cannot read the same old vote and then collide (a second
--    insert refused by the unique constraint, or an update that finds the row already
--    deleted and changes nothing). It runs as the caller, so the policies and grants
--    above apply; the vote is always the caller's own (auth.uid()).
--    It locks the discovery row first (lock_discovery_for_vote, below), before it reads
--    or writes the vote:
--      * the parent before the child, as an author's delete of the discovery does (the
--        row, then its votes by ON DELETE CASCADE). Locking the vote first and the
--        discovery second (in the recount trigger) could deadlock with that delete;
--      * votes on one discovery then run in turn, so two toggles at once end as two
--        toggles in a row do, with no vote, instead of both finding none and both
--        setting it. The next statement after the wait sees what the other committed.
--      p_vote 1 or -1 with p_toggle true (the website): the same vote again takes it
--        back, any other vote replaces it;
--      p_vote 1 or -1 with p_toggle false (the desktop app): sets it;
--      p_vote 0: removes it.
--    Returns the caller's vote afterwards (NULL for none) and the discovery's counts,
--    read in the same transaction, after the trigger has recounted them.

-- Locks one discovery row until the caller's transaction ends. It runs as its owner:
-- the caller may not lock a row it cannot update (RLS lets only the author). It returns
-- nothing, so it does not say whether a hidden discovery exists; the vote's own insert
-- policy decides whether the caller may vote on it.
create or replace function public.lock_discovery_for_vote(p_discovery_id integer)
returns void
language plpgsql
volatile
security definer
set search_path = ''
as $$
begin
  perform 1 from public.discoveries d where d.id = p_discovery_id for update;
end;
$$;

revoke all on function public.lock_discovery_for_vote(integer) from public, anon, authenticated;
grant execute on function public.lock_discovery_for_vote(integer) to authenticated;

create or replace function public.cast_discovery_vote(p_discovery_id integer, p_vote integer, p_toggle boolean)
returns table (my_vote integer, up_count integer, down_count integer)
language plpgsql
volatile
security invoker
set search_path = ''
as $$
declare
  v_user uuid := auth.uid();
  v_removed integer := 0;
begin
  if v_user is null then
    raise exception 'sign in to vote' using errcode = '42501';
  end if;
  if p_vote is null or p_vote not in (-1, 0, 1) then
    raise exception 'a vote is 1, -1 or 0' using errcode = '22023';
  end if;

  -- The discovery before the vote, held until this transaction ends (see above).
  perform public.lock_discovery_for_vote(p_discovery_id);

  if p_vote = 0 then
    delete from public.discovery_votes v
     where v.discovery_id = p_discovery_id and v.user_id = v_user;
  else
    if coalesce(p_toggle, false) then
      delete from public.discovery_votes v
       where v.discovery_id = p_discovery_id and v.user_id = v_user and v.vote = p_vote;
      get diagnostics v_removed = row_count;
    end if;
    if v_removed = 0 then
      insert into public.discovery_votes as v (discovery_id, user_id, vote)
      values (p_discovery_id, v_user, p_vote)
      on conflict (discovery_id, user_id) do update set vote = excluded.vote;
    end if;
  end if;

  return query
    select (select v.vote from public.discovery_votes v
             where v.discovery_id = p_discovery_id and v.user_id = v_user),
           d.upvotes,
           d.downvotes
      from public.discoveries d
     where d.id = p_discovery_id;
end;
$$;

revoke all on function public.cast_discovery_vote(integer, integer, boolean) from public, anon, authenticated;
grant execute on function public.cast_discovery_vote(integer, integer, boolean) to authenticated;

-- 6) Every discovery's numbers, recounted once from the votes.
update public.discoveries d
   set upvotes = c.up,
       downvotes = c.down
  from (select dd.id,
               (select count(*) from public.discovery_votes v
                 where v.discovery_id = dd.id and v.vote > 0)::integer as up,
               (select count(*) from public.discovery_votes v
                 where v.discovery_id = dd.id and v.vote < 0)::integer as down
          from public.discoveries dd) as c
 where d.id = c.id
   and (d.upvotes, d.downvotes) is distinct from (c.up, c.down);

commit;

-- Make the API see the new grants now instead of at its next schema reload.
notify pgrst, 'reload schema';

-- Verify (run after the migration).
--
-- 1. The policies. Must list exactly four rows, all for authenticated:
--
--   select policyname, cmd, roles from pg_policies
--    where schemaname = 'public' and tablename = 'discovery_votes' order by cmd;
--
-- 2. The triggers. Must list recount_discovery_votes on discovery_votes and
--    keep_discovery_vote_counts on discoveries:
--
--   select tgname, tgrelid::regclass from pg_trigger
--    where tgname in ('recount_discovery_votes', 'keep_discovery_vote_counts');
--
-- 3. The function. In the SQL editor (no signed-in user there),
--      select * from public.cast_discovery_vote(0, 1, true);
--    must FAIL with "sign in to vote", and
--      select grantee, routine_name from information_schema.routine_privileges
--       where routine_schema = 'public'
--         and routine_name in ('cast_discovery_vote', 'lock_discovery_for_vote')
--         and grantee in ('anon', 'authenticated', 'PUBLIC');
--    must list only authenticated, once for each function.
--
-- 4. The counts agree with the votes. Must return no rows:
--
--   select d.id, d.upvotes, d.downvotes from public.discoveries d
--    where (d.upvotes, d.downvotes) is distinct from (
--      (select count(*) from public.discovery_votes v where v.discovery_id = d.id and v.vote > 0)::integer,
--      (select count(*) from public.discovery_votes v where v.discovery_id = d.id and v.vote < 0)::integer);
--
-- 5. On the website, signed in, open a discovery that is not yours and press the thumb
--    up: the number beside it goes up by one and "Vote recorded" appears. Press it again:
--    it goes back down ("Vote removed"). Press the thumb down: that number goes up. Reload
--    the page: the numbers are the same.
