import { fireEvent, render, screen, within } from '@testing-library/react';
import React, { useState } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { AdvancedSection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/AdvancedSection';
import { MultiStepSourceBuilderState } from '@app/ingestV2/source/multiStepBuilder/types';
import CustomThemeProvider from '@src/CustomThemeProvider';

const useAppConfigMock = vi.fn();

vi.mock('@app/useAppConfig', () => ({
    useAppConfig: () => useAppConfigMock(),
}));

function mockSourceCliVersionEnabled(enabled: boolean) {
    useAppConfigMock.mockReturnValue({ config: { managedIngestionConfig: { sourceCliVersionEnabled: enabled } } });
}

function renderSection(version: string | undefined) {
    const updates: Partial<MultiStepSourceBuilderState>[] = [];
    const Harness = () => {
        const [state, setState] = useState<MultiStepSourceBuilderState>({
            type: 'mysql',
            config: { recipe: '{}', version },
        });
        return (
            <AdvancedSection
                state={state}
                updateState={(newState) => {
                    updates.push(newState);
                    setState((prev) => ({ ...prev, ...newState }));
                }}
            />
        );
    };
    render(
        <CustomThemeProvider>
            <Harness />
        </CustomThemeProvider>,
    );
    const lastVersion = () => updates[updates.length - 1]?.config?.version;
    return { updates, lastVersion };
}

describe('AdvancedSection CLI version', () => {
    beforeEach(() => {
        useAppConfigMock.mockReset();
    });

    it('shows the CLI version input when source versions are honored', () => {
        mockSourceCliVersionEnabled(true);
        renderSection('1.2.3');

        expect(screen.getByTestId('cli-version-input')).toBeInTheDocument();
        expect(screen.queryByText('Use bundled venv')).not.toBeInTheDocument();
    });

    it('keeps the stored version when another advanced setting changes', () => {
        mockSourceCliVersionEnabled(false);
        const { lastVersion } = renderSection('1.2.3');

        expect(screen.queryByTestId('cli-version-input')).not.toBeInTheDocument();
        const extraArgs = within(screen.getByTestId('extra-args-input')).getByRole('textbox');
        fireEvent.change(extraArgs, { target: { value: '{"A": "b"}' } });

        expect(lastVersion()).toBe('1.2.3');
    });

    it('ticking the bundled venv checkbox sets bundled, unticking restores the stored version', () => {
        mockSourceCliVersionEnabled(false);
        const { lastVersion } = renderSection('1.2.3');

        fireEvent.click(screen.getByTestId('use-bundled-venv-checkbox'));
        expect(lastVersion()).toBe('bundled');

        fireEvent.click(screen.getByTestId('use-bundled-venv-checkbox'));
        expect(lastVersion()).toBe('1.2.3');
    });

    it('shows the checkbox ticked for a bundled source', () => {
        mockSourceCliVersionEnabled(false);
        renderSection('bundled');

        expect(within(screen.getByTestId('use-bundled-venv-checkbox')).getByRole('checkbox')).toBeChecked();
    });
});
