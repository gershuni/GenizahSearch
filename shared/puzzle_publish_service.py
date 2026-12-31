# -*- coding: utf-8 -*-
"""
Puzzle Publish Service for community join publishing.

Provides CRUD operations for publishing puzzle joins to Supabase so they
are visible to the community. Each function accepts a `client` parameter
(a Supabase Client object) so it works with both web's get_user_client()
and desktop's CorrectionsClient._get_client().

Tables:
- published_joins: metadata, fragments JSON, image paths
- published_join_fragments: fragment index for reverse lookups by sys_id

Storage bucket: puzzle-images (public read)
"""

import io
import json
import logging
import uuid
from typing import Dict, List, Optional

from shared.puzzle_model import PuzzleDocument, fragments_from_dicts
from shared.puzzle_export import compose_puzzle_export
from shared.shown_shelfmark import shown_now

logger = logging.getLogger(__name__)

# ── Constants ────────────────────────────────────────────────────────

STORAGE_BUCKET = 'puzzle-images'
THUMBNAIL_SIZE = 300   # px, for feed display
EXPORT_SIZE = 3000     # px, for full-res published image


# ── Public API ───────────────────────────────────────────────────────

def publish_join(client, user_id: str, doc: PuzzleDocument, image_service) -> str:
    """
    Publish (or re-publish) a puzzle join to Supabase.

    Generates composite PNG and thumbnail, uploads to storage, and upserts
    metadata into the published_joins table. Also rebuilds the fragment
    index in published_join_fragments.

    Args:
        client: Authenticated Supabase client.
        user_id: The publishing user's UUID.
        doc: The PuzzleDocument to publish.
        image_service: PuzzleImageService for rendering the composite.

    Returns:
        The join_id (same as doc.id).
    """
    from PIL import Image

    # Generate composite PNG
    composite = compose_puzzle_export(
        doc.fragments, image_service, export_size=EXPORT_SIZE
    )

    # Fail fast if composite generation failed (no renderable fragments)
    if composite is None:
        raise ValueError("Cannot publish: composite image generation failed (no renderable fragments)")

    # Full-res PNG
    buf = io.BytesIO()
    composite.save(buf, format='PNG')
    png_bytes = buf.getvalue()

    # Thumbnail
    thumb = composite.copy()
    thumb.thumbnail((THUMBNAIL_SIZE, THUMBNAIL_SIZE), Image.LANCZOS)
    tbuf = io.BytesIO()
    thumb.save(tbuf, format='PNG')
    thumb_bytes = tbuf.getvalue()

    # Upload to storage
    image_path = f'{user_id}/{doc.id}.png'
    thumbnail_path = f'{user_id}/{doc.id}_thumb.png'

    bucket = client.storage.from_(STORAGE_BUCKET)

    try:
        bucket.upload(
            image_path, png_bytes,
            file_options={'content-type': 'image/png', 'upsert': 'true'}
        )
        bucket.upload(
            thumbnail_path, thumb_bytes,
            file_options={'content-type': 'image/png', 'upsert': 'true'}
        )

        # Extract unique shelfmarks (preserve order)
        shelfmarks = list(dict.fromkeys(
            f.shelfmark for f in doc.fragments if f.shelfmark
        ))

        # Upsert metadata row
        fragments_json = json.loads(doc.to_json())
        row_data = {
            'id': doc.id,
            'user_id': user_id,
            'local_doc_id': doc.id,
            'title': doc.title,
            'notes': doc.notes,
            'join_type': doc.join_type,
            'fragments_json': fragments_json,
            'shelfmarks': shelfmarks,
            'image_path': image_path,
            'thumbnail_path': thumbnail_path,
            'is_published': True,
        }
        client.table('published_joins').upsert(row_data).execute()

        # Rebuild fragment index: delete old, insert new
        client.table('published_join_fragments').delete().eq(
            'join_id', doc.id
        ).execute()

        frag_rows = [
            {'join_id': doc.id, 'sys_id': f.sys_id, 'shelfmark': f.shelfmark}
            for f in doc.fragments
        ]
        if frag_rows:
            client.table('published_join_fragments').insert(frag_rows).execute()
    except Exception:
        # Clean up any uploaded files to avoid orphans
        try:
            bucket.remove([image_path, thumbnail_path])
        except Exception:
            pass  # Thumbnail load failed; full image will replace it
        raise

    return doc.id


def unpublish_join(client, user_id: str, join_id: str) -> None:
    """
    Unpublish a join: set is_published=False and remove storage files.

    Args:
        client: Authenticated Supabase client.
        user_id: The owning user's UUID.
        join_id: The published join ID to unpublish.
    """
    # Soft-delete: mark as unpublished
    client.table('published_joins').update(
        {'is_published': False}
    ).eq('id', join_id).execute()

    # Remove storage files
    bucket = client.storage.from_(STORAGE_BUCKET)
    bucket.remove([
        f'{user_id}/{join_id}.png',
        f'{user_id}/{join_id}_thumb.png',
    ])


def list_published_joins(client, limit: int = 50, offset: int = 0) -> List[Dict]:
    """
    List published joins with thumbnail URLs and author names.

    Args:
        client: Supabase client (anon or authenticated).
        limit: Maximum number of results.
        offset: Pagination offset.

    Returns:
        List of dicts with id, title, notes, shelfmarks, thumbnail_url,
        user_id, author_name, created_at.
    """
    response = (
        client.table('published_joins')
        .select('id, title, notes, shelfmarks, thumbnail_path, user_id, created_at')
        .eq('is_published', True)
        .order('created_at', desc=True)
        .range(offset, offset + limit - 1)
        .execute()
    )

    rows = response.data or []
    if not rows:
        return []

    # Resolve author display names
    user_ids = list(set(r['user_id'] for r in rows))
    profiles = resolve_author_profiles(client, user_ids)

    # Build result with thumbnail URLs
    bucket = client.storage.from_(STORAGE_BUCKET)
    result = []
    for r in rows:
        thumbnail_url = ''
        if r.get('thumbnail_path'):
            thumbnail_url = bucket.get_public_url(r['thumbnail_path'])
        result.append({
            'id': r['id'],
            'title': r['title'],
            'notes': r.get('notes', ''),
            'shelfmarks': [shown_now(None, name) for name in r.get('shelfmarks') or []],
            'thumbnail_url': thumbnail_url,
            'user_id': r['user_id'],
            'author_name': profiles.get(r['user_id'], 'Anonymous'),
            'created_at': r['created_at'],
        })

    return result


def get_published_joins_for_fragment(client, sys_id: str) -> List[Dict]:
    """
    Find published joins containing a given fragment (by sys_id).

    Uses batch query to avoid N+1: fetches all matching join_ids from the
    fragment index, then fetches parent rows in a single .in_() query.

    Args:
        client: Supabase client.
        sys_id: The system ID of the fragment to look up.

    Returns:
        List of dicts with id, title, shelfmarks, thumbnail_url,
        user_id, author_name, created_at.
    """
    # Step 1: Find join_ids from fragment index
    frag_response = (
        client.table('published_join_fragments')
        .select('join_id')
        .eq('sys_id', sys_id)
        .execute()
    )
    frag_rows = frag_response.data or []
    if not frag_rows:
        return []

    join_ids = list(set(r['join_id'] for r in frag_rows))

    # Step 2: Batch-fetch parent rows (no N+1)
    pj_response = (
        client.table('published_joins')
        .select('id, title, shelfmarks, thumbnail_path, user_id, created_at')
        .in_('id', join_ids)
        .eq('is_published', True)
        .execute()
    )
    parent_rows = pj_response.data or []
    if not parent_rows:
        return []

    # Resolve author profiles
    user_ids = list(set(r['user_id'] for r in parent_rows))
    profiles = resolve_author_profiles(client, user_ids)

    bucket = client.storage.from_(STORAGE_BUCKET)
    result = []
    for r in parent_rows:
        thumbnail_url = ''
        if r.get('thumbnail_path'):
            thumbnail_url = bucket.get_public_url(r['thumbnail_path'])
        result.append({
            'id': r['id'],
            'title': r['title'],
            'shelfmarks': [shown_now(None, name) for name in r.get('shelfmarks') or []],
            'thumbnail_url': thumbnail_url,
            'user_id': r['user_id'],
            'author_name': profiles.get(r['user_id'], 'Anonymous'),
            'created_at': r['created_at'],
        })

    return result


def get_published_join_detail(client, join_id: str) -> Optional[Dict]:
    """
    Get full detail for a single published join.

    Args:
        client: Supabase client.
        join_id: The published join ID.

    Returns:
        Dict with id, title, notes, shelfmarks, fragments_json, image_url,
        thumbnail_url, user_id, author_name, created_at. Or None if not found.
    """
    response = (
        client.table('published_joins')
        .select('*')
        .eq('id', join_id)
        .execute()
    )
    rows = response.data or []
    if not rows:
        return None

    r = rows[0]
    profiles = resolve_author_profiles(client, [r['user_id']])

    bucket = client.storage.from_(STORAGE_BUCKET)
    image_url = ''
    thumbnail_url = ''
    if r.get('image_path'):
        image_url = bucket.get_public_url(r['image_path'])
    if r.get('thumbnail_path'):
        thumbnail_url = bucket.get_public_url(r['thumbnail_path'])

    return {
        'id': r['id'],
        'title': r['title'],
        'notes': r.get('notes', ''),
        'shelfmarks': [shown_now(None, name) for name in r.get('shelfmarks') or []],
        'fragments_json': r.get('fragments_json', {}),
        'image_url': image_url,
        'thumbnail_url': thumbnail_url,
        'user_id': r['user_id'],
        'author_name': profiles.get(r['user_id'], 'Anonymous'),
        'created_at': r['created_at'],
        'is_published': r.get('is_published', False),
    }


def document_from_published_detail(detail: Dict, *, new_id: Optional[str] = None,
                                   title_prefix: str = '') -> PuzzleDocument:
    """
    Build a PuzzleDocument from a ``get_published_join_detail`` result.

    Args:
        detail: The published join detail dict.
        new_id: The id for the new document. When None, the published join's
            own id is kept (the caller must then treat the document as an
            unsaved copy, never as a saved row).
        title_prefix: Text put before the published title (e.g. "Fork of: ").

    Returns:
        The PuzzleDocument (not saved anywhere).
    """
    # fragments_json is the full doc JSON (from doc.to_json())
    # It may have 'fragments' key with the list of fragment dicts
    fj = detail.get('fragments_json') or {}
    if isinstance(fj, dict) and 'fragments' in fj:
        frag_list = fj['fragments']
    elif isinstance(fj, list):
        frag_list = fj
    else:
        frag_list = []

    # Written by its author, so every field is checked here; a fragment that
    # fails is dropped with a log line.
    fragments = fragments_from_dicts(frag_list, source=f"published {detail.get('id')}")

    return PuzzleDocument(
        id=new_id or detail['id'],
        title=f"{title_prefix}{detail.get('title') or ''}",
        notes=detail.get('notes', '') or '',
        join_type=fj.get('join_type', 'physical') if isinstance(fj, dict) else 'physical',
        fragments=fragments,
        same_scale=isinstance(fj, dict) and fj.get('same_scale') is True,
    )


def openable_published_document(detail: Optional[Dict]) -> Optional[PuzzleDocument]:
    """The published puzzle ``detail`` as an unsaved document to open, keeping its id;
    None when it is not published or none of its fragments passed the checks."""
    if not detail or not detail.get('is_published'):
        return None
    doc = document_from_published_detail(detail)
    return doc if doc.fragments else None


def copy_of_published_join(client, join_id: str) -> Optional[PuzzleDocument]:
    """
    Read a published join as a new local document: a fresh UUID and the "Fork of:" title prefix.

    Requests only, so any thread may call it; nothing is saved. A caller on another thread than the
    one that owns joins.db saves the document there (``PuzzleService`` keeps one connection for one thread).

    Returns:
        The PuzzleDocument, or None when the published join is not found.
    """
    detail = get_published_join_detail(client, join_id)
    if detail is None:
        return None
    return document_from_published_detail(
        detail, new_id=str(uuid.uuid4()), title_prefix='Fork of: ')


def fork_published_join(client, join_id: str, puzzle_service) -> Optional[str]:
    """
    Fork a published join into a local PuzzleDocument.

    Creates a new local document with a fresh UUID and "Fork of:" title prefix.
    Saves it to local joins.db via the provided puzzle_service (on the web,
    the forking visitor's own saved joins, ``web/saved_joins.py``).

    Args:
        client: Supabase client.
        join_id: The published join ID to fork.
        puzzle_service: PuzzleService (or an object with the same
            ``save_document``) for local persistence.

    Returns:
        The new local document ID, or None when the published join is not found
        or the copy could not be saved.
    """
    new_doc = copy_of_published_join(client, join_id)
    return (puzzle_service.save_document(new_doc) or None) if new_doc is not None else None


def resolve_author_profiles(client, user_ids: List[str]) -> Dict[str, str]:
    """
    Batch-fetch display names from the profiles table.

    Args:
        client: Supabase client.
        user_ids: List of user UUIDs to resolve.

    Returns:
        Dict mapping user_id -> full name, else username. Missing users get "Anonymous".
    """
    if not user_ids:
        return {}

    try:
        response = (
            client.table('profiles')
            .select('id, full_name, username')
            .in_('id', user_ids)
            .execute()
        )
        # The username is the alias of anyone without a full name
        # (migrations/profiles_public_aliases.sql); a NULL name is not a name.
        profiles = {r['id']: r.get('full_name') or r.get('username')
                    for r in (response.data or []) if r.get('full_name') or r.get('username')}
    except Exception as e:
        logger.error("resolve_author_profiles failed: %s", e)
        profiles = {}

    # Fill in "Anonymous" for missing users
    return {uid: profiles.get(uid, 'Anonymous') for uid in user_ids}
