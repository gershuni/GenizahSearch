# -*- coding: utf-8 -*-
"""
Text Editor Component - Enhanced Version

Provides inline text editing functionality with:
- Original text display (read-only) with visual distinction
- Editable text area with live change detection
- Character/word count
- Auto-save drafts
- Notes field for correction comments
- Copy from original functionality
- Save locally (localStorage) option
- Save & Submit (to backend) option
"""

from nicegui import ui
from web.safe_storage import safe_user_get, safe_user_set
from web.translations import tr
from web.auth_state import GlobalAuthState
from web.supabase_client import create_correction
from typing import Optional, Callable
from datetime import datetime
import asyncio
import json


# localStorage key prefix for local edits
LOCAL_EDITS_KEY = 'genizah_local_edits'

# Auto-save interval in seconds
AUTO_SAVE_INTERVAL = 30


def get_local_edits() -> dict:
    """Get all local edits from storage."""
    return safe_user_get(LOCAL_EDITS_KEY, {})


def save_local_edit(document_id: str, page_number: int, text: str, original_text: str, notes: str = ""):
    """Save an edit locally."""
    edits = get_local_edits()
    key = f"{document_id}_{page_number}"
    edits[key] = {
        "document_id": document_id,
        "page_number": page_number,
        "text": text,
        "original_text": original_text,
        "notes": notes,
        "timestamp": str(datetime.now())
    }
    safe_user_set(LOCAL_EDITS_KEY, edits)


def get_local_edit(document_id: str, page_number: int) -> Optional[dict]:
    """Get a local edit if it exists."""
    edits = get_local_edits()
    key = f"{document_id}_{page_number}"
    return edits.get(key)


def delete_local_edit(document_id: str, page_number: int):
    """Delete a local edit."""
    edits = get_local_edits()
    key = f"{document_id}_{page_number}"
    if key in edits:
        del edits[key]
        safe_user_set(LOCAL_EDITS_KEY, edits)


def count_words(text: str) -> int:
    """Count words in Hebrew/mixed text."""
    if not text:
        return 0
    # Split on whitespace and filter empty strings
    words = [w for w in text.split() if w.strip()]
    return len(words)


def count_changes(original: str, edited: str) -> dict:
    """Count approximate changes between original and edited text."""
    orig_words = set(original.split()) if original else set()
    edit_words = set(edited.split()) if edited else set()

    added = len(edit_words - orig_words)
    removed = len(orig_words - edit_words)

    return {"added": added, "removed": removed}


def create_edit_text_dialog(
    document_id: str,
    page_number: int,
    original_text: str,
    shelfmark: str = "",
    on_save: Optional[Callable] = None,
    image_url: Optional[str] = None,
    ie_id: Optional[str] = None,
):
    """
    Create an enhanced text editing dialog. *ie_id*: the volume *page_number* is in, where it is known.

    Args:
        document_id: System ID of the document
        page_number: Page number within the document
        original_text: The original text to edit
        shelfmark: Display name for the document
        on_save: Optional callback when text is saved/submitted
        image_url: Optional URL for manuscript image to display

    Returns:
        The dialog object
    """
    dialog = ui.dialog().props('maximized persistent')

    # Check for existing local edit
    local_edit = get_local_edit(document_id, page_number)
    initial_text = local_edit['text'] if local_edit else original_text
    initial_notes = local_edit.get('notes', '') if local_edit else ''

    # State tracking
    has_unsaved_changes = {'value': False}
    auto_save_timer = {'timer': None}

    with dialog:
        with ui.card().classes('w-full h-full').style('display: flex; flex-direction: column;'):
            # ============================================
            # HEADER
            # ============================================
            with ui.row().classes('w-full items-center justify-between p-4 border-b gs-rule gs-ground'):
                with ui.column().classes('gap-1'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('edit_note').classes('text-2xl text-primary')
                        ui.label(tr('Edit Transcription')).classes('text-xl font-bold')
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('description', size='xs').classes('gs-faint')
                        ui.label(f"{shelfmark}").classes('text-sm gs-secondary')
                        ui.label('•').classes('gs-faint')
                        ui.label(f"{tr('Page')} {page_number}").classes('text-sm gs-secondary')

                with ui.row().classes('items-center gap-2'):
                    # Status indicators
                    if local_edit:
                        with ui.row().classes('items-center gap-1 px-2 py-1 gs-soft-warning rounded'):
                            ui.icon('drafts', size='xs').classes('text-warning')
                            ui.label(tr('Draft saved')).classes('text-xs text-warning')

                    # Close button with confirmation
                    async def close_with_confirm():
                        if has_unsaved_changes['value']:
                            with ui.dialog() as confirm_dialog, ui.card():
                                ui.label(tr('Unsaved changes')).classes('text-lg font-bold')
                                ui.label(tr('You have unsaved changes. Are you sure you want to close?')).classes('text-sm')
                                with ui.row().classes('justify-end gap-2 mt-4'):
                                    ui.button(tr('Cancel'), on_click=confirm_dialog.close).props('flat')
                                    def close_both():
                                        confirm_dialog.close()
                                        dialog.close()
                                    ui.button(tr('Close without saving'), on_click=close_both).props('flat color=negative')
                            confirm_dialog.open()
                        else:
                            dialog.close()

                    ui.button(icon='close', on_click=close_with_confirm).props('flat round')

            # ============================================
            # TOOLBAR
            # ============================================
            with ui.row().classes('w-full items-center justify-between px-4 py-2 border-b gs-rule gs-surface'):
                with ui.row().classes('items-center gap-4'):
                    # Character count displays
                    char_count_label = ui.label(f"{len(initial_text)} {tr('characters')}").classes('text-xs gs-muted')
                    word_count_label = ui.label(f"{count_words(initial_text)} {tr('words')}").classes('text-xs gs-muted')
                    changes_label = ui.label('').classes('text-xs text-info')

                with ui.row().classes('items-center gap-2'):
                    # Copy from original button
                    async def copy_original():
                        edited_textarea.value = original_text
                        update_counts()
                        ui.notify(tr('Original text copied'), type='info')

                    ui.button(tr('Reset to original'), icon='restart_alt', on_click=copy_original).props(
                        'flat dense size=sm'
                    ).classes('text-xs')

                    # Keyboard shortcuts help
                    with ui.button(icon='keyboard', on_click=lambda: shortcuts_dialog.open()).props('flat dense size=sm'):
                        ui.tooltip(tr('Keyboard shortcuts'))

            # ============================================
            # MAIN CONTENT - Side by Side (Image + Text)
            # ============================================
            with ui.row().classes('w-full p-4 gap-4').style(
                'height: 65vh; overflow: hidden;'
            ):
                # LEFT SIDE - Manuscript Image (or Original Text if no image)
                with ui.column().style('flex: 1; min-width: 0; height: 100%;'):
                    if image_url:
                        ui.label(tr('Manuscript Image')).classes('font-bold text-sm gs-secondary mb-2')

                        with ui.card().classes('w-full').style(
                            'height: calc(65vh - 40px); background: var(--image-frame); border-radius: 8px; overflow: auto;'
                        ):
                            with ui.element('div').style(
                                'display: flex; align-items: center; justify-content: center; min-height: 100%; padding: 16px;'
                            ):
                                # Convert proxy URL to direct NLI URL if needed
                                import re
                                NLI_IIIF_BASE = "https://iiif.nli.org.il/IIIFv21"
                                direct_url = image_url

                                # If it's our proxy URL, convert to direct NLI URL
                                if "/api/nli_image/" in image_url:
                                    fl_match = re.search(r'/api/nli_image/(\d+)', image_url)
                                    if fl_match:
                                        direct_url = f"{NLI_IIIF_BASE}/FL{fl_match.group(1)}/full/2000,/0/default.jpg"

                                # Use json.dumps for proper JS string escaping (handles backticks, backslashes, etc.)
                                safe_url = json.dumps(direct_url)[1:-1]  # Remove surrounding quotes
                                safe_doc_id = json.dumps(document_id or '')[1:-1]  # Remove surrounding quotes
                                page_idx = page_number - 1 if page_number else 0

                                # Add JavaScript fallback function via add_body_html (scripts not allowed in ui.html)
                                fallback_script = '''
                                <script>
                                if (!window.editorImageFallback) {
                                    window.editorImageFallback = async function(img, sysId, pageIdx) {
                                        if (!sysId || img.dataset.triedManifest) {
                                            img.style.display='none';
                                            img.parentElement.innerHTML='<div style="text-align:center;color:var(--text-on-image-frame-muted);padding:20px;">Image not available</div>';
                                            return;
                                        }
                                        img.dataset.triedManifest = 'true';
                                        try {
                                            const resp = await fetch(`https://iiif.nli.org.il/IIIFv21/DOCID/PNX_MANUSCRIPTS${sysId}-1/manifest`);
                                            if (!resp.ok) throw new Error('Manifest not found');
                                            const data = await resp.json();
                                            const flIds = [];
                                            if (data.sequences && data.sequences[0]) {
                                                for (const canvas of data.sequences[0].canvases || []) {
                                                    const svc = canvas.images?.[0]?.resource?.service?.['@id'] || '';
                                                    const m = svc.match(/FL(\\d+)/);
                                                    if (m) flIds.push(m[1]);
                                                }
                                            }
                                            if (flIds.length > 0) {
                                                const idx = Math.min(pageIdx || 0, flIds.length - 1);
                                                img.src = `https://iiif.nli.org.il/IIIFv21/FL${flIds[idx]}/full/2000,/0/default.jpg`;
                                                return;
                                            }
                                        } catch(e) { console.error('Manifest fetch failed:', e); }
                                        img.style.display='none';
                                        img.parentElement.innerHTML='<div style="text-align:center;color:var(--text-on-image-frame-muted);padding:20px;">Image not available</div>';
                                    };
                                }
                                </script>
                                '''
                                ui.add_body_html(fallback_script)

                                # Image element only (no script)
                                img_html = f'''<img src="{safe_url}"
                                     style="max-width: 100%; max-height: 60vh; object-fit: contain;"
                                     onerror="editorImageFallback(this, '{safe_doc_id}', {page_idx})"
                                />'''
                                ui.html(img_html, sanitize=False)
                    else:
                        # Fallback to original text if no image
                        with ui.row().classes('items-center gap-2 mb-2'):
                            ui.icon('lock', size='xs').classes('gs-faint')
                            ui.label(tr('Original Text')).classes('font-bold text-sm gs-secondary')
                            ui.label(f"({tr('read-only')})").classes('text-xs gs-faint')

                        with ui.card().classes('w-full').style(
                            'height: calc(65vh - 40px); background: var(--bg-secondary); border: 1px solid var(--border-light); border-radius: 8px; overflow: auto;'
                        ):
                            ui.textarea(value=original_text).classes(
                                'w-full font-mono text-sm'
                            ).props('readonly borderless').style(
                                'direction: rtl; text-align: right; resize: none; '
                                'background: transparent; color: var(--text-secondary); min-height: 100%;'
                            )

                # Divider
                ui.element('div').style('width: 1px; background: var(--border-light);')

                # RIGHT SIDE - Editable text
                with ui.column().style('flex: 1; min-width: 0; height: 100%;'):
                    with ui.row().classes('items-center gap-2 mb-2'):
                        ui.icon('edit', size='xs').classes('text-primary')
                        ui.label(tr('Your Correction')).classes('font-bold text-sm text-primary')
                        unsaved_indicator = ui.label('').classes('text-xs text-warning')

                    with ui.card().classes('w-full').style(
                        'height: calc(65vh - 40px); border: 2px solid var(--q-primary); border-radius: 8px; overflow: hidden;'
                    ):
                        edited_textarea = ui.textarea(value=initial_text).classes(
                            'w-full h-full font-mono text-sm'
                        ).props('borderless autofocus').style(
                            'direction: rtl; text-align: right; resize: none;'
                        )

            # ============================================
            # NOTES SECTION
            # ============================================
            with ui.expansion(tr('Add notes about your correction'), icon='note_add').classes(
                'w-full px-4'
            ).props('dense'):
                notes_textarea = ui.textarea(
                    value=initial_notes,
                    placeholder=tr('Explain what you changed and why (optional)')
                ).classes('w-full').props('outlined dense').style('direction: rtl;')

            # ============================================
            # FOOTER
            # ============================================
            with ui.row().classes('w-full items-center justify-between p-4 border-t gs-rule gs-ground'):
                # Left: Info about permissions
                with ui.row().classes('items-center gap-2'):
                    if not GlobalAuthState.is_logged_in():
                        ui.icon('info').classes('text-warning')
                        ui.label(tr('Login to submit corrections to the system')).classes('text-sm text-warning')
                    elif GlobalAuthState.is_admin() or GlobalAuthState.is_editor():
                        ui.icon('check_circle').classes('text-positive')
                        role_name = 'Admin' if GlobalAuthState.is_admin() else 'Editor'
                        ui.label(f'{role_name} - {tr("Changes apply immediately")}').classes('text-sm text-positive')
                    else:
                        ui.icon('info').classes('text-info')
                        ui.label(tr('Your corrections will be reviewed before publishing')).classes('text-sm text-info')

                # Right: Action buttons
                with ui.row().classes('gap-2'):
                    # Discard local changes (if exists)
                    if local_edit:
                        async def discard_local():
                            delete_local_edit(document_id, page_number)
                            ui.notify(tr('Local draft deleted'), type='info')
                            has_unsaved_changes['value'] = False
                            dialog.close()
                            if on_save:
                                on_save()

                        ui.button(tr('Discard draft'), icon='delete_outline', on_click=discard_local).props(
                            'flat color=negative'
                        )

                    # Save locally
                    async def save_locally():
                        text = edited_textarea.value
                        notes = notes_textarea.value
                        if text == original_text and not notes:
                            ui.notify(tr('No changes to save'), type='warning')
                            return
                        save_local_edit(document_id, page_number, text, original_text, notes)
                        has_unsaved_changes['value'] = False
                        unsaved_indicator.text = ''
                        ui.notify(tr('Draft saved locally'), type='positive')

                    ui.button(tr('Save Draft'), icon='save', on_click=save_locally).props('outline')

                    # Submit to Supabase
                    def save_and_submit():
                        if not GlobalAuthState.is_logged_in():
                            ui.notify(tr('Please login first'), type='negative')
                            return

                        user_id = GlobalAuthState.get_user_id()
                        if not user_id:
                            ui.notify(tr('User not found'), type='negative')
                            return

                        text = edited_textarea.value
                        notes = notes_textarea.value

                        if text == original_text:
                            ui.notify(tr('No changes to submit'), type='warning')
                            return

                        # Show loading
                        submit_btn.props('loading')

                        # Determine status based on role
                        status = 'approved' if (GlobalAuthState.is_admin() or GlobalAuthState.is_editor()) else 'pending'

                        # Submit to Supabase
                        result = create_correction(
                            author_id=user_id,
                            sys_id=document_id,
                            shelfmark=shelfmark if shelfmark else '',
                            page_number=page_number,
                            original_text=original_text,
                            corrected_text=text,
                            notes=notes if notes else '',
                            status=status,
                            ie_id=ie_id
                        )

                        submit_btn.props(remove='loading')

                        if "error" in result:
                            ui.notify(result["error"], type='negative')
                        else:
                            # Clear local edit if exists
                            delete_local_edit(document_id, page_number)
                            has_unsaved_changes['value'] = False

                            # Show different message based on role
                            if GlobalAuthState.is_admin() or GlobalAuthState.is_editor():
                                ui.notify(tr('Correction published successfully'), type='positive')
                            else:
                                ui.notify(tr('Correction submitted for review'), type='positive')

                            dialog.close()
                            if on_save:
                                on_save()

                    submit_btn = ui.button(
                        tr('Submit Correction'),
                        on_click=save_and_submit
                    ).props('color=primary')

                    if not GlobalAuthState.is_logged_in():
                        submit_btn.props('disable')

            # ============================================
            # Helper functions
            # ============================================
            def update_counts():
                text = edited_textarea.value
                char_count_label.text = f"{len(text)} {tr('characters')}"
                word_count_label.text = f"{count_words(text)} {tr('words')}"

                # Show change indicator
                if text != original_text:
                    changes = count_changes(original_text, text)
                    if changes['added'] > 0 or changes['removed'] > 0:
                        changes_label.text = f"+{changes['added']} / -{changes['removed']} {tr('words changed')}"
                    has_unsaved_changes['value'] = True
                    unsaved_indicator.text = f"• {tr('unsaved')}"
                else:
                    changes_label.text = ''
                    has_unsaved_changes['value'] = False
                    unsaved_indicator.text = ''

            # Bind text change handler
            edited_textarea.on('input', lambda: update_counts())

            # Auto-save timer - saves draft locally every AUTO_SAVE_INTERVAL seconds
            def do_auto_save():
                """Periodic auto-save callback for NiceGUI timer."""
                if has_unsaved_changes['value']:
                    text = edited_textarea.value
                    notes = notes_textarea.value
                    if text != original_text:
                        save_local_edit(document_id, page_number, text, original_text, notes)
                        ui.notify(tr('Auto-saved'), type='info', position='bottom-right', timeout=1500)

            # Start auto-save loop (asyncio to avoid parent_slot error)
            async def _auto_save_loop():
                while True:
                    await asyncio.sleep(AUTO_SAVE_INTERVAL)
                    if dialog.is_deleted or edited_textarea.is_deleted or notes_textarea.is_deleted:
                        break
                    try:
                        # This task has no page of its own (NiceGUI keeps one
                        # per task): without it the "Auto-saved" notice raised
                        # after the first save and ended the loop.
                        with dialog:
                            do_auto_save()
                    except Exception:
                        break  # Error in loop iteration; break out gracefully
            asyncio.ensure_future(_auto_save_loop())

        # ============================================
        # Keyboard shortcuts dialog
        # ============================================
        shortcuts_dialog = ui.dialog()
        with shortcuts_dialog, ui.card().classes('p-4'):
            ui.label(tr('Keyboard Shortcuts')).classes('text-lg font-bold mb-4')
            shortcuts = [
                ('Ctrl + S', tr('Save draft locally')),
                ('Ctrl + Enter', tr('Submit correction')),
                ('Ctrl + Z', tr('Undo')),
                ('Ctrl + Shift + Z', tr('Redo')),
                ('Esc', tr('Close editor')),
            ]
            for key, desc in shortcuts:
                with ui.row().classes('items-center gap-4 py-1'):
                    ui.label(key).classes('font-mono gs-ground-raised px-2 py-1 rounded text-sm')
                    ui.label(desc).classes('text-sm')
            ui.button(tr('Close'), on_click=shortcuts_dialog.close).props('flat').classes('mt-4')

    return dialog


def create_edit_button(
    document_id: str,
    page_number: int,
    original_text: str,
    shelfmark: str = "",
    on_save: Optional[Callable] = None,
    size: str = "sm",
    image_url: Optional[str] = None,
    ie_id: Optional[str] = None,
):
    """
    Create an edit text button that opens the edit dialog.

    Args:
        document_id: System ID of the document
        page_number: Page number within the document
        original_text: The original text to edit
        shelfmark: Display name for the document
        on_save: Optional callback when text is saved/submitted
        size: Button size (sm, md, lg)
        image_url: Optional URL for manuscript image

    Returns:
        The button element
    """
    # Check for local edit
    local_edit = get_local_edit(document_id, page_number)

    def open_editor():
        dialog = create_edit_text_dialog(
            document_id=document_id,
            page_number=page_number,
            original_text=original_text,
            shelfmark=shelfmark,
            on_save=on_save,
            image_url=image_url,
            ie_id=ie_id
        )
        dialog.open()

    with ui.row().classes('items-center gap-1'):
        btn = ui.button(
            tr('Edit'),
            icon='edit',
            on_click=open_editor
        ).props(f'flat dense size={size}').classes('text-xs')

        if local_edit:
            ui.badge(tr('draft')).props('color=warning floating').classes('text-xs')

    return btn
