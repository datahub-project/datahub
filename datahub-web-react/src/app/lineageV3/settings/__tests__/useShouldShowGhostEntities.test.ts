import { act } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import useShouldShowGhostEntities from '@app/lineageV3/settings/useShouldShowGhostEntities';
import { renderHook } from '@utils/test-utils/renderHook';

import { EntityType } from '@types';

const KEY = 'lineageV2__showGhostEntities';

const flags = vi.hoisted(() => ({ lineageShowHiddenEdgesDefault: true, schemaFieldLineageIgnoreStatus: false }));

vi.mock('@app/useAppConfig', () => ({
    useAppConfig: () => ({ config: { featureFlags: flags } }),
}));

describe('useShouldShowGhostEntities', () => {
    beforeEach(() => {
        localStorage.clear();
        flags.lineageShowHiddenEdgesDefault = true;
    });

    it.each([true, false])('uses the admin default (%s) when the user has no saved choice', (adminDefault) => {
        flags.lineageShowHiddenEdgesDefault = adminDefault;
        const { result } = renderHook(() => useShouldShowGhostEntities(EntityType.Dataset));
        expect(result.current[0]).toBe(adminDefault);
    });

    it.each([
        { saved: false, adminDefault: true },
        { saved: true, adminDefault: false },
    ])("prefers the user's saved choice ($saved) over the admin default ($adminDefault)", ({ saved, adminDefault }) => {
        flags.lineageShowHiddenEdgesDefault = adminDefault;
        localStorage.setItem(KEY, String(saved));
        const { result } = renderHook(() => useShouldShowGhostEntities(EntityType.Dataset));
        expect(result.current[0]).toBe(saved);
    });

    it('persists the choice made through the setter', () => {
        const { result } = renderHook(() => useShouldShowGhostEntities(EntityType.Dataset));
        act(() => result.current[1](false));
        expect(result.current[0]).toBe(false);
        expect(localStorage.getItem(KEY)).toBe('false');
    });
});
