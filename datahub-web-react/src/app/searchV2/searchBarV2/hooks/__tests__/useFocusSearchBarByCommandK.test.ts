import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import useFocusElementByCommandK from '@app/searchV2/searchBarV2/hooks/useFocusSearchBarByCommandK';
import { renderHook } from '@utils/test-utils/renderHook';

function mockPlatform(userAgent: string) {
    vi.spyOn(window.navigator, 'userAgent', 'get').mockReturnValue(userAgent);
}

const MAC_USER_AGENT = 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)';
const LINUX_USER_AGENT = 'Mozilla/5.0 (X11; Linux x86_64)';

function pressK(init: KeyboardEventInit) {
    const event = new KeyboardEvent('keydown', {
        key: 'k',
        keyCode: 75,
        cancelable: true,
        ...init,
    } as KeyboardEventInit);
    document.dispatchEvent(event);
    return event;
}

function setup(disable?: boolean) {
    const input = document.createElement('input');
    document.body.appendChild(input);
    const ref = { current: input };
    renderHook(() => useFocusElementByCommandK(ref, disable));
    return input;
}

describe('useFocusElementByCommandK', () => {
    beforeEach(() => {
        mockPlatform(LINUX_USER_AGENT);
    });

    afterEach(() => {
        document.body.innerHTML = '';
        vi.restoreAllMocks();
    });

    it('focuses the element and prevents the browser default on Ctrl+K off Mac', () => {
        const input = setup();
        const event = pressK({ ctrlKey: true });
        expect(document.activeElement).toBe(input);
        expect(event.defaultPrevented).toBe(true);
    });

    it('focuses the element on Cmd+K on Mac', () => {
        mockPlatform(MAC_USER_AGENT);
        const input = setup();
        const event = pressK({ metaKey: true });
        expect(document.activeElement).toBe(input);
        expect(event.defaultPrevented).toBe(true);
    });

    it('ignores Ctrl+K on Mac', () => {
        mockPlatform(MAC_USER_AGENT);
        const input = setup();
        const event = pressK({ ctrlKey: true });
        expect(document.activeElement).not.toBe(input);
        expect(event.defaultPrevented).toBe(false);
    });

    it('matches K by keyCode on a non-Latin layout', () => {
        const input = setup();
        pressK({ ctrlKey: true, key: 'л' });
        expect(document.activeElement).toBe(input);
    });

    it('leaves Ctrl+Shift+K to the browser', () => {
        const input = setup();
        const event = pressK({ ctrlKey: true, shiftKey: true });
        expect(document.activeElement).not.toBe(input);
        expect(event.defaultPrevented).toBe(false);
    });

    it('does nothing when disabled', () => {
        const input = setup(true);
        const event = pressK({ ctrlKey: true });
        expect(document.activeElement).not.toBe(input);
        expect(event.defaultPrevented).toBe(false);
    });

    it('leaves the shortcut to the browser while the element is not mounted', () => {
        renderHook(() => useFocusElementByCommandK({ current: null }));
        const event = pressK({ ctrlKey: true });
        expect(event.defaultPrevented).toBe(false);
    });
});
