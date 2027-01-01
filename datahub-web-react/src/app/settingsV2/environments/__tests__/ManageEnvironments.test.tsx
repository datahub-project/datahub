import { MockedProvider } from '@apollo/client/testing';
import { toast } from '@components';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';

import { ManageEnvironments } from '@app/settingsV2/environments/ManageEnvironments';
import themes from '@conf/theme/themes';

import { EntityType } from '@types';

const DEFAULT_ENVIRONMENTS = [
    {
        urn: 'urn:li:customFabricType:PERF',
        type: EntityType.CustomFabricType,
        id: 'PERF',
        properties: { displayName: 'Performance', description: 'Load tests' },
        deprecation: null,
    },
    {
        urn: 'urn:li:customFabricType:OLD',
        type: EntityType.CustomFabricType,
        id: 'OLD',
        properties: null,
        deprecation: { deprecated: true, note: 'Retired', actor: 'urn:li:corpuser:admin' },
    },
];

const settings = {
    enabled: true,
    canManage: true,
    environments: DEFAULT_ENVIRONMENTS as unknown[],
    loadFails: false,
};
const refetch = vi.fn();

vi.mock('@app/context/useUserContext', () => ({
    useUserContext: () => ({ platformPrivileges: { manageCustomFabricTypes: settings.canManage } }),
}));

vi.mock('@app/useAppConfig', () => ({
    useAppConfig: () => ({ config: { featureFlags: { customFabricTypesEnabled: settings.enabled } } }),
}));

vi.mock('@graphql/customFabricType.generated', () => ({
    useListCustomFabricTypesQuery: () =>
        settings.loadFails
            ? { loading: false, refetch, error: new Error('unavailable'), data: undefined }
            : {
                  loading: false,
                  refetch,
                  data: {
                      listCustomFabricTypes: {
                          start: 0,
                          count: settings.environments.length,
                          total: settings.environments.length,
                          customFabricTypes: settings.environments,
                      },
                  },
              },
    useCreateCustomFabricTypeMutation: () => [vi.fn(), { loading: false }],
    useUpdateCustomFabricTypeMutation: () => [vi.fn(), { loading: false }],
    useDeleteCustomFabricTypeMutation: () => [vi.fn()],
}));

const page = () => (
    <MockedProvider mocks={[]} addTypename={false}>
        <ThemeProvider theme={themes.themeV2}>
            <ManageEnvironments />
        </ThemeProvider>
    </MockedProvider>
);

const renderPage = () => render(page());

describe('ManageEnvironments', () => {
    beforeEach(() => {
        settings.enabled = true;
        settings.canManage = true;
        settings.environments = DEFAULT_ENVIRONMENTS;
        settings.loadFails = false;
        refetch.mockReset();
        refetch.mockResolvedValue({});
    });

    afterEach(() => {
        vi.restoreAllMocks();
    });

    it('explains that custom environments are off, with nothing to manage', () => {
        settings.enabled = false;
        renderPage();

        expect(screen.getByText('Custom environments are turned off')).toBeInTheDocument();
        expect(screen.queryByTestId('create-environment-button')).not.toBeInTheDocument();
        expect(screen.queryByText('Performance')).not.toBeInTheDocument();
    });

    it('lists environments by display name, marks deprecated ones, and lets a manager act on them', () => {
        renderPage();

        expect(screen.getByText('Performance')).toBeInTheDocument();
        expect(screen.getByText('PERF')).toBeInTheDocument();
        expect(screen.getByText('OLD')).toBeInTheDocument();
        expect(screen.getAllByText('Deprecated')).toHaveLength(1);
        expect(screen.getByTestId('create-environment-button')).toBeInTheDocument();
        expect(screen.getByTestId('environment-actions-PERF')).toBeInTheDocument();
    });

    it('says a search matched nothing instead of offering to create the first environment', () => {
        renderPage();

        fireEvent.change(screen.getByPlaceholderText('Search environments...'), { target: { value: 'nomatch' } });

        expect(screen.getByText('No matching environments')).toBeInTheDocument();
        expect(screen.queryByText('No custom environments')).not.toBeInTheDocument();
    });

    it('moves back to the last page when the list shrinks under the current one', () => {
        const environment = (id: string) => ({
            urn: `urn:li:customFabricType:${id}`,
            type: EntityType.CustomFabricType,
            id,
            properties: null,
            deprecation: null,
        });
        settings.environments = Array.from({ length: 11 }, (_, i) => environment(`ENV_${i}`));
        vi.spyOn(window, 'scrollTo').mockImplementation(() => {});
        const { rerender } = renderPage();
        fireEvent.click(screen.getByRole('button', { name: 'Page 2' }));
        expect(screen.getByText('ENV_10')).toBeInTheDocument();

        settings.environments = settings.environments.slice(0, 10);
        rerender(page());

        expect(screen.getByText('ENV_0')).toBeInTheDocument();
    });

    it('shows a load error with a retry, not the empty state, when the list fails to load', () => {
        settings.loadFails = true;
        vi.spyOn(toast, 'error').mockImplementation(() => 'id');
        renderPage();

        expect(screen.queryByText('No custom environments')).not.toBeInTheDocument();
        fireEvent.click(screen.getByText('Retry'));
        expect(refetch).toHaveBeenCalled();
    });

    it('shows the list read-only without the manage privilege', () => {
        settings.canManage = false;
        renderPage();

        expect(screen.getByText('Performance')).toBeInTheDocument();
        expect(screen.queryByTestId('create-environment-button')).not.toBeInTheDocument();
        expect(screen.queryByTestId('environment-actions-PERF')).not.toBeInTheDocument();
    });
});
