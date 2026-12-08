import { toast } from '@components';
import { act } from '@testing-library/react';
import { useHistory, useLocation } from 'react-router';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import {
    useAssertionURNCopyLink,
    useDeleteAssertionMutationWithCache,
    useOpenAssertionDetailModal,
} from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/hooks';
import { getQueryParams } from '@app/entityV2/shared/tabs/Dataset/Validations/assertionUtils';
import { copyTextToClipboard } from '@app/utils/copyTextToClipboard';
import { renderHook } from '@utils/test-utils/renderHook';

import { useDeleteAssertionMutation } from '@graphql/assertion.generated';

// Mock alchemy toast
vi.mock('@components', async (importOriginal) => {
    const actual = await importOriginal<typeof import('@components')>();
    return {
        ...actual,
        toast: {
            success: vi.fn(),
            error: vi.fn(),
            warning: vi.fn(),
            info: vi.fn(),
            loading: vi.fn(),
            destroy: vi.fn(),
        },
    };
});

vi.mock('react-router', () => ({
    useLocation: vi.fn(),
    useHistory: vi.fn(),
}));

vi.mock('@app/entityV2/shared/tabs/Dataset/Validations/assertionUtils', () => ({
    getQueryParams: vi.fn(),
}));

vi.mock('@graphql/assertion.generated', () => ({
    useDeleteAssertionMutation: vi.fn(),
}));

describe('useDeleteAssertionMutationWithCache', () => {
    it('evicts a successfully deleted assertion from Apollo cache', () => {
        const mutation = vi.fn();
        let update;
        (useDeleteAssertionMutation as unknown as ReturnType<typeof vi.fn>).mockImplementation((options) => {
            update = options.update;
            return [mutation, { loading: false }];
        });
        const baseUpdate = vi.fn();
        const cache = {
            identify: vi.fn().mockReturnValue('Assertion:urn:li:assertion:test'),
            evict: vi.fn(),
            gc: vi.fn(),
        };

        const { result } = renderHook(() =>
            useDeleteAssertionMutationWithCache({ update: baseUpdate } as Parameters<
                typeof useDeleteAssertionMutationWithCache
            >[0]),
        );
        update(cache, { data: { deleteAssertion: true } }, { variables: { urn: 'urn:li:assertion:test' } });

        expect(result.current[0]).toBe(mutation);
        expect(baseUpdate).toHaveBeenCalled();
        expect(cache.identify).toHaveBeenCalledWith({
            __typename: 'Assertion',
            urn: 'urn:li:assertion:test',
        });
        expect(cache.evict).toHaveBeenCalledWith({ id: 'Assertion:urn:li:assertion:test' });
        expect(cache.gc).toHaveBeenCalled();
    });

    it('does not evict when deletion is not acknowledged', () => {
        let update;
        (useDeleteAssertionMutation as unknown as ReturnType<typeof vi.fn>).mockImplementation((options) => {
            update = options.update;
            return [vi.fn(), { loading: false }];
        });
        const cache = {
            identify: vi.fn(),
            evict: vi.fn(),
            gc: vi.fn(),
        };

        renderHook(() => useDeleteAssertionMutationWithCache());
        update(cache, { data: { deleteAssertion: false } }, { variables: { urn: 'urn:li:assertion:test' } });

        expect(cache.evict).not.toHaveBeenCalled();
        expect(cache.gc).not.toHaveBeenCalled();
    });
});

describe('copyTextToClipboard', () => {
    const originalClipboard = navigator.clipboard;
    const originalExecCommand = document.execCommand;

    afterEach(() => {
        document.body.replaceChildren();
        Object.defineProperty(navigator, 'clipboard', { configurable: true, value: originalClipboard, writable: true });
        Object.defineProperty(document, 'execCommand', {
            configurable: true,
            value: originalExecCommand,
            writable: true,
        });
    });

    it('falls back to execCommand when the Clipboard API is unavailable', async () => {
        const execCommand = vi.fn().mockReturnValue(true);
        Object.defineProperty(navigator, 'clipboard', { configurable: true, value: undefined });
        Object.defineProperty(document, 'execCommand', { configurable: true, value: execCommand });

        const copyControl = document.createElement('button');
        document.body.appendChild(copyControl);
        copyControl.focus();

        await copyTextToClipboard('urn:li:assertion:test');

        expect(execCommand).toHaveBeenCalledWith('copy');
        expect(document.querySelector('textarea')).toBeNull();
        // Focus goes back to the control the user copied from.
        expect(document.activeElement).toBe(copyControl);
    });
});

// ---------------------------------------------------------------------------
// useAssertionURNCopyLink
// ---------------------------------------------------------------------------

describe('useAssertionURNCopyLink', () => {
    const TEST_URN = 'urn:li:assertion:abc123';
    const mockWriteText = vi.fn();

    beforeEach(() => {
        Object.defineProperty(navigator, 'clipboard', {
            configurable: true,
            value: { writeText: mockWriteText },
            writable: true,
        });
    });

    afterEach(() => {
        vi.clearAllMocks();
    });

    it('returns a callable function', () => {
        const { result } = renderHook(() => useAssertionURNCopyLink(TEST_URN));
        expect(typeof result.current).toBe('function');
    });

    it('calls clipboard.writeText with a URL that encodes the assertion URN', async () => {
        mockWriteText.mockResolvedValueOnce(undefined);
        const { result } = renderHook(() => useAssertionURNCopyLink(TEST_URN));

        await act(async () => {
            await result.current();
        });

        const expectedUrl = new URL(window.location.href);
        expectedUrl.searchParams.set('assertion_urn', TEST_URN);
        expect(mockWriteText).toHaveBeenCalledWith(expectedUrl.href);
    });

    it('shows a success message when the clipboard write succeeds', async () => {
        mockWriteText.mockResolvedValueOnce(undefined);
        const { result } = renderHook(() => useAssertionURNCopyLink(TEST_URN));

        await act(async () => {
            await result.current();
        });

        expect(toast.success).toHaveBeenCalledWith('Link copied to clipboard!');
        expect(toast.error).not.toHaveBeenCalled();
    });

    it('shows an error message when the clipboard write fails', async () => {
        mockWriteText.mockRejectedValueOnce(new Error('clipboard denied'));
        const { result } = renderHook(() => useAssertionURNCopyLink(TEST_URN));

        await act(async () => {
            await result.current();
        });

        expect(toast.error).toHaveBeenCalledWith('Failed to copy link to clipboard.');
        expect(toast.success).not.toHaveBeenCalled();
    });
});

// ---------------------------------------------------------------------------
// useOpenAssertionDetailModal
// ---------------------------------------------------------------------------

describe('useOpenAssertionDetailModal', () => {
    const mockReplace = vi.fn();
    const mockSetFocusUrn = vi.fn();

    const mockLocation = (search: string, pathname = '/dataset/test') => {
        (useLocation as unknown as ReturnType<typeof vi.fn>).mockReturnValue({ search, pathname });
    };

    beforeEach(() => {
        (useHistory as unknown as ReturnType<typeof vi.fn>).mockReturnValue({ replace: mockReplace });
        (getQueryParams as unknown as ReturnType<typeof vi.fn>).mockReturnValue(null);
        mockLocation('');
    });

    afterEach(() => {
        vi.clearAllMocks();
    });

    it('returns the assertionUrnParam from getQueryParams', () => {
        (getQueryParams as unknown as ReturnType<typeof vi.fn>).mockReturnValue('urn%3Ali%3Aassertion%3Atest');
        mockLocation('?assertion_urn=urn%3Ali%3Aassertion%3Atest');

        const { result } = renderHook(() => useOpenAssertionDetailModal(mockSetFocusUrn));

        expect(result.current.assertionUrnParam).toBe('urn%3Ali%3Aassertion%3Atest');
    });

    it('calls setFocusAssertionUrn with the decoded URN when the param is present', () => {
        const encoded = 'urn%3Ali%3Aassertion%3Atest';
        (getQueryParams as unknown as ReturnType<typeof vi.fn>).mockReturnValue(encoded);
        mockLocation(`?assertion_urn=${encoded}`);

        renderHook(() => useOpenAssertionDetailModal(mockSetFocusUrn));

        expect(mockSetFocusUrn).toHaveBeenCalledWith('urn:li:assertion:test');
    });

    it('rejects malformed assertion URNs', () => {
        const encoded = encodeURIComponent('https://example.com/assertion');
        (getQueryParams as unknown as ReturnType<typeof vi.fn>).mockReturnValue(encoded);
        mockLocation(`?assertion_urn=${encoded}`);

        renderHook(() => useOpenAssertionDetailModal(mockSetFocusUrn));

        expect(mockSetFocusUrn).not.toHaveBeenCalled();
        expect(toast.error).toHaveBeenCalled();
        expect(mockReplace).not.toHaveBeenCalled();
    });

    it('removes assertion_urn from the URL and calls history.replace', () => {
        const encoded = 'urn%3Ali%3Aassertion%3Atest';
        (getQueryParams as unknown as ReturnType<typeof vi.fn>).mockReturnValue(encoded);
        mockLocation(`?assertion_urn=${encoded}&tab=assertions`, '/dataset/test');

        renderHook(() => useOpenAssertionDetailModal(mockSetFocusUrn));

        expect(mockReplace).toHaveBeenCalledWith('/dataset/test?tab=assertions');
    });

    it('calls history.replace with a trailing "?" when assertion_urn is the only param', () => {
        const encoded = 'urn%3Ali%3Aassertion%3Atest';
        (getQueryParams as unknown as ReturnType<typeof vi.fn>).mockReturnValue(encoded);
        mockLocation(`?assertion_urn=${encoded}`, '/dataset/test');

        renderHook(() => useOpenAssertionDetailModal(mockSetFocusUrn));

        expect(mockReplace).toHaveBeenCalledWith('/dataset/test?');
    });

    it('does not call setFocusAssertionUrn when the param is absent', () => {
        (getQueryParams as unknown as ReturnType<typeof vi.fn>).mockReturnValue(null);
        mockLocation('');

        renderHook(() => useOpenAssertionDetailModal(mockSetFocusUrn));

        expect(mockSetFocusUrn).not.toHaveBeenCalled();
    });

    it('does not call history.replace when the param is absent', () => {
        (getQueryParams as unknown as ReturnType<typeof vi.fn>).mockReturnValue(null);
        mockLocation('');

        renderHook(() => useOpenAssertionDetailModal(mockSetFocusUrn));

        expect(mockReplace).not.toHaveBeenCalled();
    });

    it('returns null assertionUrnParam when the param is absent', () => {
        (getQueryParams as unknown as ReturnType<typeof vi.fn>).mockReturnValue(null);
        mockLocation('');

        const { result } = renderHook(() => useOpenAssertionDetailModal(mockSetFocusUrn));

        expect(result.current.assertionUrnParam).toBeNull();
    });
});
