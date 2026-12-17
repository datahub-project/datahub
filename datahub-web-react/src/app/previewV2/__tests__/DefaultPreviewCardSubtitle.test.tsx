import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';

import { PreviewType } from '@app/entityV2/Entity';
import DefaultPreviewCard from '@app/previewV2/DefaultPreviewCard';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

const URN = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.sales.ord_hdr,PROD)';

function renderCard(
    subtitle?: React.ReactNode,
    { name = 'CUST_ID', onClick }: { name?: string; onClick?: () => void } = {},
) {
    render(
        <MockedProvider>
            <TestPageContainer>
                <DefaultPreviewCard
                    name={name}
                    onClick={onClick}
                    subtitle={subtitle}
                    urn={URN}
                    url="/dataset/ord_hdr/Columns"
                    data={null}
                    entityType={EntityType.SchemaField}
                    previewType={PreviewType.SEARCH}
                />
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('DefaultPreviewCard subtitle', () => {
    it('shows the subtitle right under the title link', () => {
        renderCard(<div data-testid="second-line">of ord_hdr</div>);
        const titleLink = screen.getByTestId('entity-title').closest('a');
        expect(titleLink?.nextElementSibling).toBe(screen.getByTestId('second-line'));
    });

    it('shows only the title when there is no subtitle', () => {
        renderCard();
        expect(screen.getByTestId('entity-title').textContent).toBe('CUST_ID');
        expect(screen.queryByTestId('second-line')).toBeNull();
        expect(screen.getByTestId('entity-title').closest('a')?.nextElementSibling).toBeNull();
    });

    // The title link moved into a variable to sit above the subtitle; it must behave as before.
    it('keeps the title link reporting clicks and falling back to the urn for a missing name', () => {
        const onClick = vi.fn();
        renderCard(<div data-testid="second-line">of ord_hdr</div>, { name: '', onClick });
        const title = screen.getByTestId('entity-title');
        expect(title.textContent).toBe(URN);
        fireEvent.click(title);
        expect(onClick).toHaveBeenCalledTimes(1);
    });
});
