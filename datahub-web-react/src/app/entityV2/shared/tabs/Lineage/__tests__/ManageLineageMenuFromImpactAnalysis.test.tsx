import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import ManageLineageMenuForImpactAnalysis from '@app/entityV2/shared/tabs/Lineage/ManageLineageMenuFromImpactAnalysis';
import { Direction } from '@app/lineageV3/types';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

function openMenu() {
    const setVisualizeViewInEditMode = vi.fn();
    render(
        <MockedProvider>
            <TestPageContainer>
                <ManageLineageMenuForImpactAnalysis
                    entityType={EntityType.Dataset}
                    canEditLineage
                    // Upstream is disabled, as on a non-center node
                    disableUpstream
                    setVisualizeViewInEditMode={setVisualizeViewInEditMode}
                    menuIcon={<button type="button">Edit</button>}
                />
            </TestPageContainer>
        </MockedProvider>,
    );
    fireEvent.click(screen.getByText('Edit'));
    return setVisualizeViewInEditMode;
}

describe('ManageLineageMenuForImpactAnalysis', () => {
    it('renders each option as a single menu item that opens edit mode', () => {
        const setVisualizeViewInEditMode = openMenu();

        const downstream = screen.getByTestId('edit-downstream-lineage');
        expect(downstream.closest('[role="menuitem"]')?.parentElement?.closest('[role="menuitem"]')).toBeNull();

        fireEvent.click(downstream);
        expect(setVisualizeViewInEditMode).toHaveBeenCalledWith(true, Direction.Downstream);
    });

    it('does not open edit mode from a disabled option', () => {
        const setVisualizeViewInEditMode = openMenu();

        const upstream = screen.getByTestId('edit-upstream-lineage');
        expect(upstream.closest('[role="menuitem"]')).toHaveAttribute('aria-disabled', 'true');

        fireEvent.click(upstream);
        expect(setVisualizeViewInEditMode).not.toHaveBeenCalled();
    });
});
