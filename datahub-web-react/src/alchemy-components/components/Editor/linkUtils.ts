import { isSafeHref } from '@components/components/Editor/readOnlyHtml';

/**
 * In an editable document a plain click on a link has to place the cursor, so
 * editors can still change the link text. Cmd-click (Ctrl-click off Mac) is the
 * usual editor convention for following the link instead.
 */
export function isFollowLinkClick(event: Pick<MouseEvent, 'metaKey' | 'ctrlKey'>): boolean {
    return event.metaKey || event.ctrlKey;
}

/**
 * Opens a link from the editor in a new tab. The href is authored content, so
 * it goes through the same scheme check the read-only renderer uses.
 */
export function openEditorLink(href: string | null | undefined): boolean {
    if (!href || !isSafeHref(href)) return false;
    window.open(href, '_blank', 'noopener,noreferrer');
    return true;
}
