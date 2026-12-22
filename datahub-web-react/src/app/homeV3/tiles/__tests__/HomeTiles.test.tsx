import { act, render, screen } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import HomeTiles from '@app/homeV3/tiles/HomeTiles';
import { buildSlotContext } from '@app/mfeframework/slots/slotContextBuilders';

const { tileEntries, mountErrors } = vi.hoisted(() => ({
    tileEntries: { current: [] as any[] },
    mountErrors: { current: {} as Record<string, () => void> },
}));

vi.mock('@app/mfeframework/slots/useResolveSlot', () => ({
    useResolveSlot: (slot: string) => (slot === 'home.tile' ? tileEntries.current : []),
}));

vi.mock('@app/mfeframework/MFEConfigurableContainer', () => ({
    useSlotPrincipal: () => ({ user: 'urn:li:corpuser:jdoe' }),
    MFEMount: ({ config, onError }: { config: { id: string }; onError?: () => void }) => {
        if (onError) mountErrors.current[config.id] = onError;
        return <div>tile {config.id}</div>;
    },
}));

vi.mock('react-router-dom', async () => {
    const actual = await vi.importActual<any>('react-router-dom');
    return { ...actual, useHistory: () => ({ push: vi.fn() }) };
});

const THEME = { colors: { bg: 'white', border: 'grey', shadowXs: 'none' } };

const tile = (id: string) => ({
    id,
    label: id,
    remoteEntry: 'http://localhost:3003/remoteEntry.js',
    module: 'm/mountTile',
    flags: { enabled: true },
    placement: { slot: 'home.tile', contractVersion: '1.0.0' },
});

function renderTiles() {
    return render(
        <ThemeProvider theme={THEME as any}>
            <HomeTiles />
        </ThemeProvider>,
    );
}

describe('HomeTiles', () => {
    beforeEach(() => {
        tileEntries.current = [];
        mountErrors.current = {};
    });

    it('renders nothing when no home.tile entry is configured', () => {
        renderTiles();
        expect(screen.queryByTestId('home-tiles')).toBeNull();
    });

    it('renders each home.tile entry in config order', () => {
        tileEntries.current = [tile('first'), tile('second')];
        renderTiles();
        expect(screen.getByTestId('home-tiles').textContent).toBe('tile firsttile second');
    });

    it('leaves out a tile whose remote fails', () => {
        tileEntries.current = [tile('first'), tile('second')];
        renderTiles();
        act(() => mountErrors.current.first());
        expect(screen.getByTestId('home-tiles').textContent).toBe('tile second');
    });

    it('builds the home.tile context with navigate', () => {
        const navigate = vi.fn();
        const ctx = buildSlotContext(tile('t') as any, { navigate, principal: { user: 'urn:li:corpuser:jdoe' } });
        expect(ctx).toEqual({
            slot: 'home.tile',
            contractVersion: '1.0.0',
            navigate,
            principal: { user: 'urn:li:corpuser:jdoe' },
        });
    });
});
