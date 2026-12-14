import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';
import { Route } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import UserProfile from '@app/entityV2/user/UserProfile';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const URN = 'urn:li:corpuser:jdoe';
const userQueryResult = vi.hoisted(() => ({ current: {} as Record<string, unknown> }));

vi.mock('@graphql/user.generated', () => ({
    useGetUserQuery: () => ({ data: userQueryResult.current, loading: false, error: undefined, refetch: vi.fn() }),
    useGetUserOwnedAssetsQuery: () => ({ data: undefined }),
}));
vi.mock('@app/entityV2/user/useGetUserGroupUrns', () => ({
    default: () => ({ groupUrns: [], data: {}, loading: false }),
}));
vi.mock('@app/entityV2/user/UserAssets', () => ({ UserAssets: () => null }));
vi.mock('@app/entityV2/user/UserSidebar', () => ({ default: () => null }));
vi.mock('@app/sharedV2/EntityHead', () => ({ EntityHead: () => null }));
// Stand-in that shows what the real tab would read from the entity context.
vi.mock('@app/entityV2/shared/tabs/Properties/PropertiesTab', () => ({
    PropertiesTab: () => {
        const { entityData } = useEntityData();
        return <ul>{entityData?.customProperties?.map((p) => <li key={p.key}>{`${p.key}=${p.value}`}</li>)}</ul>;
    },
}));

function renderProfile(customProperties: Array<{ key: string; value: string }>, path = '/user/x') {
    userQueryResult.current = {
        corpUser: {
            urn: URN,
            type: 'CORP_USER',
            username: 'jdoe',
            info: { displayName: 'Jane Doe' },
            properties: { customProperties },
            groups: { relationships: [], total: 0 },
            roles: { relationships: [] },
        },
    };
    render(
        <MockedProvider>
            <TestPageContainer initialEntries={[path]}>
                <Route path="/user/:urn">
                    <UserProfile urn={URN} />
                </Route>
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('UserProfile properties tab', () => {
    it('shows the custom properties in a Properties tab', async () => {
        renderProfile([{ key: 'companyName', value: 'Acme' }], '/user/x/properties');
        expect(screen.getByText('Properties')).toBeInTheDocument();
        expect(await screen.findByText('companyName=Acme')).toBeInTheDocument();
    });

    it('hides the Properties tab when the user has no custom properties', () => {
        renderProfile([]);
        expect(screen.getByText('Owner Of')).toBeInTheDocument();
        expect(screen.queryByText('Properties')).not.toBeInTheDocument();
    });
});
