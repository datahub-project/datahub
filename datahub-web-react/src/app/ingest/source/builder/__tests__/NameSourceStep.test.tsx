import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import { NameSourceStep } from '@app/ingest/source/builder/NameSourceStep';
import { SourceBuilderState } from '@app/ingest/source/builder/types';
import CustomThemeProvider from '@src/CustomThemeProvider';

const useAppConfigMock = vi.fn();

vi.mock('@app/useAppConfig', () => ({
    useAppConfig: () => useAppConfigMock(),
}));

vi.mock('@app/domainV2/OwnersSection', () => ({ default: () => null }));

function renderStep(state: SourceBuilderState, updateState = vi.fn()) {
    render(
        <CustomThemeProvider>
            <NameSourceStep
                state={state}
                updateState={updateState}
                prev={vi.fn()}
                submit={vi.fn()}
                goTo={vi.fn()}
                cancel={vi.fn()}
                ingestionSources={[]}
                isEditing={false}
            />
        </CustomThemeProvider>,
    );
    fireEvent.click(screen.getByText('Advanced'));
    return updateState;
}

describe('NameSourceStep CLI version', () => {
    beforeEach(() => {
        useAppConfigMock.mockReset();
    });

    it('shows the CLI version input when source versions are honored', () => {
        useAppConfigMock.mockReturnValue({ config: { managedIngestionConfig: { sourceCliVersionEnabled: true } } });
        renderStep({ config: { version: '1.2.3' } });

        expect(screen.getByTestId('cli-version-input')).toBeInTheDocument();
        expect(screen.queryByTestId('use-bundled-venv-checkbox')).not.toBeInTheDocument();
    });

    it('replaces the CLI version input with a bundled venv checkbox', () => {
        useAppConfigMock.mockReturnValue({ config: { managedIngestionConfig: { sourceCliVersionEnabled: false } } });
        const updateState = renderStep({ config: { version: '1.2.3' } });

        expect(screen.queryByTestId('cli-version-input')).not.toBeInTheDocument();
        fireEvent.click(screen.getByTestId('use-bundled-venv-checkbox'));

        expect(updateState).toHaveBeenLastCalledWith(
            expect.objectContaining({ config: expect.objectContaining({ version: 'bundled' }) }),
        );
    });
});
