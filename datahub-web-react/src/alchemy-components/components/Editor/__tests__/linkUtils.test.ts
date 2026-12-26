import { afterEach, describe, expect, it, vi } from 'vitest';

import { isFollowLinkClick, openEditorLink } from '@components/components/Editor/linkUtils';

describe('isFollowLinkClick', () => {
    it('follows on Cmd-click or Ctrl-click only', () => {
        expect(isFollowLinkClick({ metaKey: true, ctrlKey: false })).toBe(true);
        expect(isFollowLinkClick({ metaKey: false, ctrlKey: true })).toBe(true);
        expect(isFollowLinkClick({ metaKey: false, ctrlKey: false })).toBe(false);
    });
});

describe('openEditorLink', () => {
    afterEach(() => {
        vi.restoreAllMocks();
    });

    it('opens safe links in a new tab without an opener', () => {
        const open = vi.spyOn(window, 'open').mockImplementation(() => null);

        expect(openEditorLink('https://example.com/docs')).toBe(true);
        expect(openEditorLink('/dataset/urn:li:dataset:abc')).toBe(true);

        expect(open).toHaveBeenCalledWith('https://example.com/docs', '_blank', 'noopener,noreferrer');
        expect(open).toHaveBeenCalledTimes(2);
    });

    it('refuses empty and unsafe links', () => {
        const open = vi.spyOn(window, 'open').mockImplementation(() => null);

        expect(openEditorLink('')).toBe(false);
        expect(openEditorLink(undefined)).toBe(false);
        // eslint-disable-next-line no-script-url -- hostile href the helper must refuse
        expect(openEditorLink('javascript:alert(1)')).toBe(false);
        expect(openEditorLink('//evil.example.com')).toBe(false);

        expect(open).not.toHaveBeenCalled();
    });
});
