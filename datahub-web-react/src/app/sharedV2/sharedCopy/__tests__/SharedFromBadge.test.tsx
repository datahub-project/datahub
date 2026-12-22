import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, waitFor } from '@testing-library/react';
import React from 'react';

import SharedFromBadge from '@app/sharedV2/sharedCopy/SharedFromBadge';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { CustomPropertiesEntry, SubTypes } from '@types';

const LINK_URN = 'urn:li:dataset:(urn:li:dataPlatform:glue,consumer.db.orders_link,PROD)';
const ORIGIN_URN = 'urn:li:dataset:(urn:li:dataPlatform:glue,producer.db.orders,PROD)';

function properties(values: Record<string, string>): CustomPropertiesEntry[] {
    return Object.entries(values).map(([key, value]) => ({ key, value, associatedUrn: LINK_URN }));
}

function renderBadge(
    customProperties: CustomPropertiesEntry[],
    subTypes: SubTypes = { typeNames: ['Table', 'Shared Copy'] },
) {
    return render(
        <MockedProvider mocks={[]} addTypename={false}>
            <TestPageContainer>
                <SharedFromBadge customProperties={customProperties} subTypes={subTypes} />
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('SharedFromBadge', () => {
    it('shows the origin, linked, and its account on hover', async () => {
        const { getByTestId, findByTestId, getAllByRole, queryByTestId } = renderBadge(
            properties({
                shared_copy_origin_urn: ORIGIN_URN,
                shared_copy_origin_account: '111122223333',
                shared_copy_origin_database: 'db',
                shared_copy_origin_table: 'orders',
            }),
        );

        // The pill itself stays short: no account ID, and the link lives in the popover.
        expect(getByTestId('shared-from-badge')).not.toHaveTextContent('111122223333');

        fireEvent.mouseEnter(getByTestId('shared-from-badge'));
        const details = await findByTestId('shared-copy-origin');

        expect(details).toHaveTextContent('db.orders');
        expect(details).toHaveTextContent('111122223333');
        await waitFor(() =>
            expect(decodeURIComponent(details.querySelector('a')?.getAttribute('href') || '')).toContain(ORIGIN_URN),
        );
        const links = getAllByRole('link');
        expect(links).toHaveLength(1);
        expect(details).toContainElement(links[0]);
        expect(queryByTestId('shared-copy-origin-not-linked')).toBeNull();
    });

    it('names the origin without a link when its URN is unresolved', async () => {
        const { getByTestId, findByTestId } = renderBadge(
            properties({ shared_copy_origin_account: '111122223333', shared_copy_origin_table: 'orders' }),
        );

        fireEvent.mouseEnter(getByTestId('shared-from-badge'));
        const details = await findByTestId('shared-copy-origin');

        expect(details).toHaveTextContent('orders');
        expect(details.querySelector('a')).toBeNull();
        expect(details).toContainElement(getByTestId('shared-copy-origin-not-linked'));
    });

    it('names the origin by its account when the table name is missing', async () => {
        const { getByTestId, findByTestId } = renderBadge(properties({ shared_copy_origin_account: '111122223333' }));

        fireEvent.mouseEnter(getByTestId('shared-from-badge'));
        const details = await findByTestId('shared-copy-origin');
        expect(getByTestId('shared-copy-origin-name')).toHaveTextContent('111122223333');
        // Named once: no separate account line repeating it.
        expect(details.textContent?.match(/111122223333/g)).toHaveLength(1);
    });

    it('still marks a shared copy whose owning account is unknown', async () => {
        const { getByTestId, findByTestId } = renderBadge(
            properties({ shared_copy_origin_database: 'db', shared_copy_origin_table: 'orders' }),
        );

        fireEvent.mouseEnter(getByTestId('shared-from-badge'));
        const details = await findByTestId('shared-copy-origin');
        expect(getByTestId('shared-copy-origin-name')).toHaveTextContent('db.orders');
        expect(details.querySelector('a')).toBeNull();
    });

    it('renders nothing for a dataset that is not a shared copy', () => {
        const { queryByTestId } = renderBadge(properties({ classification: 'parquet' }));

        expect(queryByTestId('shared-from-badge')).toBeNull();
    });

    it('renders nothing for origin keys on a dataset without the Shared Copy subtype', () => {
        const { queryByTestId } = renderBadge(
            properties({ shared_copy_origin_urn: ORIGIN_URN, shared_copy_origin_table: 'orders' }),
            { typeNames: ['Table'] },
        );

        expect(queryByTestId('shared-from-badge')).toBeNull();
    });
});
