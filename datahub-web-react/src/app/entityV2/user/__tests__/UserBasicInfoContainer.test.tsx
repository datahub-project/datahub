import { MockedProvider } from '@apollo/client/testing';
import { getDefaultNormalizer, render, screen } from '@testing-library/react';
import React from 'react';

import { UserBasicInfoContainer } from '@app/entityV2/user/UserBasicInfoContainer';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const BASE_PROPS = {
    name: 'Jane Doe',
    dataHubRoleName: '',
    email: 'jane@example.com',
    role: 'Engineer',
    slack: undefined,
    phone: undefined,
};

describe('UserBasicInfoContainer', () => {
    it('shows the team and links the manager to their profile', () => {
        render(
            <MockedProvider>
                <TestPageContainer>
                    <UserBasicInfoContainer
                        {...BASE_PROPS}
                        team="Data Platform, Analytics,"
                        country={undefined}
                        manager={{ urn: 'urn:li:corpuser:jdoe', name: 'John Doe' }}
                    />
                </TestPageContainer>
            </MockedProvider>,
        );
        // Exact whitespace: a department that already contains ", " must not gain a second space.
        expect(
            screen.getByText('Data Platform, Analytics', {
                normalizer: getDefaultNormalizer({ trim: false, collapseWhitespace: false }),
            }),
        ).toBeInTheDocument();
        expect(screen.getByRole('link', { name: 'John Doe' })).toHaveAttribute('href', '/user/urn:li:corpuser:jdoe');
    });

    it('shows the country name for an ISO code and the raw value otherwise', () => {
        const { rerender } = render(
            <MockedProvider>
                <TestPageContainer>
                    <UserBasicInfoContainer {...BASE_PROPS} team={undefined} country="es" manager={undefined} />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(screen.getByText('Spain')).toBeInTheDocument();

        rerender(
            <MockedProvider>
                <TestPageContainer>
                    <UserBasicInfoContainer {...BASE_PROPS} team={undefined} country="Narnia" manager={undefined} />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(screen.getByText('Narnia')).toBeInTheDocument();
    });

    it('hides the team, country and manager rows when they are empty', () => {
        render(
            <MockedProvider>
                <TestPageContainer>
                    <UserBasicInfoContainer {...BASE_PROPS} team=" , " country={undefined} manager={undefined} />
                </TestPageContainer>
            </MockedProvider>,
        );
        expect(screen.getByText('jane@example.com')).toBeInTheDocument();
        expect(screen.queryByText(/,/)).not.toBeInTheDocument();
        expect(screen.queryByRole('link')).not.toBeInTheDocument();
    });
});
