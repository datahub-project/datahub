import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it } from 'vitest';

import SyncedOrShared from '@app/entityV2/shared/containers/profile/sidebar/shared/SyncedOrShared';
import { ActionType } from '@app/entityV2/shared/containers/profile/sidebar/shared/utils';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const TIME = Date.now() - 2 * 60 * 60 * 1000;

describe('SyncedOrShared', () => {
    it('keeps the visible status as the row name and describes it with the open hover card', () => {
        render(
            <MockedProvider addTypename={false}>
                <TestPageContainer>
                    <SyncedOrShared
                        labelText="Metadata Synced:"
                        time={TIME}
                        platformName="dbt"
                        type={ActionType.SYNC}
                    />
                </TestPageContainer>
            </MockedProvider>,
        );

        const row = screen.getByText('Metadata Synced:').closest('[tabindex="0"]') as HTMLElement;
        expect(row).not.toHaveAttribute('aria-label');

        fireEvent.focus(row);

        const card = screen.getByRole('dialog', { name: 'Metadata sync' });
        expect(card).toHaveTextContent('Last synced');
        expect(row).toHaveAccessibleDescription(expect.stringContaining('Last synced'));
    });
});
