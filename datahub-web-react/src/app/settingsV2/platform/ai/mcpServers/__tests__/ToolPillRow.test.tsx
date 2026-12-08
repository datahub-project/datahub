import { act, render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it } from 'vitest';

import { ToolPillRow } from '@app/settingsV2/platform/ai/mcpServers/ToolPillRow';
import CustomThemeProvider from '@src/CustomThemeProvider';

describe('ToolPillRow', () => {
    it('lets keyboard users focus the +N pill to see the hidden tools', async () => {
        // jsdom lays nothing out, so no pill fits and every tool sits behind "+N".
        render(
            <CustomThemeProvider>
                <ToolPillRow items={[{ label: 'search' }, { label: 'add_tags' }]} />
            </CustomThemeProvider>,
        );
        const more = screen.getByTestId('mcp-tool-pill-more');
        expect(more).toHaveTextContent('+2');

        act(() => more.focus());

        expect(more).toHaveFocus();
        expect(await screen.findByRole('tooltip')).toHaveTextContent('add_tags');
    });
});
