import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import { IncidentList } from '@app/entityV2/shared/tabs/Incident/IncidentList';
import { PAGE_SIZE } from '@app/entityV2/shared/tabs/Incident/incidentUtils';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { useGetEntityIncidentsQuery } from '@graphql/incident.generated';
import { IncidentState } from '@types';

vi.mock('@graphql/incident.generated', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@graphql/incident.generated')>()),
    useGetEntityIncidentsQuery: vi.fn(),
}));

const renderResolvedIncidents = (count: number, error?: Error) => {
    const incidents = Array.from({ length: count }, (_, id) => ({
        urn: `urn:li:incident:${id}`,
        incidentStatus: { state: IncidentState.Resolved },
    }));
    vi.mocked(useGetEntityIncidentsQuery).mockReturnValue({
        error,
        data: { entity: { incidents: { incidents } } },
    } as any);
    render(
        <MockedProvider>
            <TestPageContainer>
                <IncidentList />
            </TestPageContainer>
        </MockedProvider>,
    );
};

describe('IncidentList without rows', () => {
    it('says how many incidents are resolved when none is active', () => {
        renderResolvedIncidents(2);

        expect(screen.getByText('There are no active incidents')).toBeInTheDocument();
        expect(screen.getByText('2 resolved incidents')).toBeInTheDocument();
    });

    it('only says that nothing matches when older incidents may be missing', () => {
        renderResolvedIncidents(PAGE_SIZE);

        expect(screen.getByText('No incidents match your current filters and search criteria')).toBeInTheDocument();
    });

    it('says that loading failed', () => {
        renderResolvedIncidents(0, new Error('timeout'));

        expect(screen.getByText('Failed to load results! An unexpected error occurred.')).toBeInTheDocument();
    });
});
