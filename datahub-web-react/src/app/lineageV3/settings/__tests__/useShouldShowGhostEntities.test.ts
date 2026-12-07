import { act } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import useShouldShowGhostEntities from '@app/lineageV3/settings/useShouldShowGhostEntities';
import { renderHook } from '@utils/test-utils/renderHook';

import { EntityType } from '@types';

const KEY = 'lineageV2__showGhostEntities';

vi.mock('@app/useAppConfig', () => ({
    useAppConfig: () => ({
        config: { featureFlags: { lineageShowHiddenEdgesDefault: true, schemaFieldLineageIgnoreStatus: false } },
    }),
}));

describe('useShouldShowGhostEntities', () => {
    beforeEach(() => localStorage.clear());

    it('uses the admin default when the user has no saved choice', () => {
        const { result } = renderHook(() => useShouldShowGhostEntities(EntityType.Dataset));
        expect(result.current[0]).toBe(true);
    });

    it("prefers the user's saved choice over the admin default", () => {
        localStorage.setItem(KEY, 'false');
        const { result } = renderHook(() => useShouldShowGhostEntities(EntityType.Dataset));
        expect(result.current[0]).toBe(false);
    });

    it('persists the choice made through the setter', () => {
        const { result } = renderHook(() => useShouldShowGhostEntities(EntityType.Dataset));
        act(() => result.current[1](false));
        expect(result.current[0]).toBe(false);
        expect(localStorage.getItem(KEY)).toBe('false');
    });
});
