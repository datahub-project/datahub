import { render } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import { ViewBuilder } from '@app/entityV2/view/builder/ViewBuilder';
import { ViewBuilderMode } from '@app/entityV2/view/builder/types';
import { ViewBuilderState } from '@app/entityV2/view/types';
import { LogicalOperatorType } from '@app/sharedV2/queryBuilder/builder/types';

import { DataHubViewType } from '@types';

const mocks = vi.hoisted(() => ({
    updateView: vi.fn(),
    handleGraphQLError: vi.fn(),
    submit: undefined as ((state: unknown) => void) | undefined,
}));

vi.mock('@apollo/client', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@apollo/client')>()),
    useApolloClient: () => ({}),
}));

vi.mock('@graphql/view.generated', () => ({
    useUpdateViewMutation: () => [mocks.updateView],
    useCreateViewMutation: () => [vi.fn()],
}));

vi.mock('@app/sharedV2/handleGraphQLError', () => ({ default: mocks.handleGraphQLError }));

vi.mock('@app/context/useUserContext', () => ({
    useUserContext: () => ({ localState: {}, updateLocalState: vi.fn() }),
}));

vi.mock('@app/search/useSearchAndBrowseVersion', () => ({ useSearchVersion: () => 'v2' }));

// Capture the modal's submit so the test drives a save without rendering the form.
vi.mock('@app/entityV2/view/builder/ViewBuilderModal', () => ({
    ViewBuilderModal: (props: { onSubmit: (state: unknown) => void }) => {
        mocks.submit = props.onSubmit;
        return null;
    },
}));

vi.mock('react-i18next', () => ({
    useTranslation: () => ({ t: (key: string) => key }),
}));

const STATE: ViewBuilderState = {
    viewType: DataHubViewType.Personal,
    name: 'Analysts',
    searchTemplate: 'urn:li:searchTemplate:someone-elses',
    definition: {
        entityTypes: [],
        logicalPredicate: {
            type: 'logical',
            operator: LogicalOperatorType.AND,
            operands: [{ type: 'property', property: 'platform', operator: 'equals', values: ['urn:li:x'] }],
        },
    },
};

describe('ViewBuilder save errors', () => {
    it('hands a refused save to the GraphQL error handler, which shows a validator reason', async () => {
        const refusal = { graphQLErrors: [{ message: 'View names search template ...' }] };
        mocks.updateView.mockReturnValue(Promise.reject(refusal));
        render(<ViewBuilder mode={ViewBuilderMode.EDITOR} urn="urn:li:dataHubView:a" initialState={STATE} />);

        mocks.submit?.(STATE);

        await vi.waitFor(() =>
            expect(mocks.handleGraphQLError).toHaveBeenCalledWith({
                error: refusal,
                defaultMessage: 'builder.saveError',
            }),
        );
        expect(mocks.updateView.mock.calls[0][0].variables.input.definition.searchTemplate).toBe(STATE.searchTemplate);
    });
});
