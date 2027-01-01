import { MockedProvider } from '@apollo/client/testing';
import { toast } from '@components';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import IngestionSourceNavigationButtons from '@app/ingestV2/source/multiStepBuilder/IngestionSourceNavigationButtons';
import { ConnectionDetailsStep } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/ConnectionDetailsStep';
import { MultiStepSourceBuilderState } from '@app/ingestV2/source/multiStepBuilder/types';
import { mapSourceTypeAliases } from '@app/ingestV2/source/utils';
import { MultiStepFormProvider } from '@app/sharedV2/forms/multiStepForm/MultiStepFormContext';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { IngestionSource } from '@types';

// The sections pull in GraphQL and large form trees, so only their inputs are stubbed here.
vi.mock('@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/NameAndOwnersSection', () => ({
    NameAndOwnersSection: ({
        sourceName,
        updateSourceName,
    }: {
        sourceName: string;
        updateSourceName: (name: string) => void;
    }) => <input aria-label="name" value={sourceName} onChange={(e) => updateSourceName(e.target.value)} />,
}));
vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/RecipeSection',
    () => ({
        RecipeSection: ({
            displayRecipe,
            setStagedRecipe,
        }: {
            displayRecipe: string;
            setStagedRecipe: (recipe: string) => void;
        }) => <textarea aria-label="recipe" value={displayRecipe} onChange={(e) => setStagedRecipe(e.target.value)} />,
    }),
);
vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/sections/syncScheduleSection/ScheduleSection',
    () => ({ ScheduleSection: () => null }),
);
vi.mock('@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/AdvancedSection', () => ({
    AdvancedSection: () => null,
}));

const BANNER_TEXT = /Snowflake is deprecating username \+ password authentication/;

function renderStep(type: string, config: Record<string, string>) {
    const state: MultiStepSourceBuilderState = {
        type,
        config: { recipe: JSON.stringify({ source: { type, config } }) },
    };
    return render(
        <MockedProvider mocks={[]} addTypename={false}>
            <TestPageContainer>
                <MultiStepFormProvider steps={[]} initialState={state}>
                    <ConnectionDetailsStep />
                </MultiStepFormProvider>
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('ConnectionDetailsStep Snowflake password-auth deprecation banner', () => {
    it('shows the banner for a Snowflake password-auth recipe', () => {
        const { getByText, container } = renderStep('snowflake', {
            authentication_type: 'DEFAULT_AUTHENTICATOR',
            password: 'secret', // noqa: secret gitleaks:allow - dummy test fixture
        });

        expect(getByText(BANNER_TEXT)).toBeInTheDocument();
        expect(container.querySelector('a[href$="migrate-to-key-pair-auth"]')).not.toBeNull();
    });

    it('hides the banner for a Snowflake key-pair recipe', () => {
        const { queryByText } = renderStep('snowflake', {
            authentication_type: 'KEY_PAIR_AUTHENTICATOR',
            private_key: '-----BEGIN PRIVATE KEY-----',
        });

        expect(queryByText(BANNER_TEXT)).toBeNull();
    });

    it('hides the banner for a non-Snowflake recipe with a password', () => {
        const { queryByText } = renderStep('mysql', {
            password: 'secret', // noqa: secret gitleaks:allow - dummy test fixture
        });

        expect(queryByText(BANNER_TEXT)).toBeNull();
    });
});

describe('ConnectionDetailsStep saving an existing source', () => {
    const onSubmit = vi.fn();
    const warningToast = vi.spyOn(toast, 'warning');

    beforeEach(() => {
        onSubmit.mockReset().mockResolvedValue(undefined);
        warningToast.mockClear();
    });

    function renderEditor(storedType: string, recipeType = storedType) {
        const config = { recipe: JSON.stringify({ source: { type: recipeType, config: { host: 'old' } } }) };
        const ingestionSource = { urn: 'urn:li:dataHubIngestionSource:test', type: storedType, config };
        render(
            <MockedProvider mocks={[]} addTypename={false}>
                <TestPageContainer>
                    <MultiStepFormProvider<MultiStepSourceBuilderState>
                        steps={[{ key: 'connectionDetails', label: 'Connection details', content: null }]}
                        initialState={{
                            ...mapSourceTypeAliases({ type: storedType }),
                            name: 'my source',
                            config,
                            isEditing: true,
                            ingestionSource: ingestionSource as IngestionSource,
                        }}
                        onSubmit={onSubmit}
                    >
                        <ConnectionDetailsStep />
                        <IngestionSourceNavigationButtons />
                    </MultiStepFormProvider>
                </TestPageContainer>
            </MockedProvider>,
        );
    }

    const recipeOf = (type: string, host: string) => `source:\n    type: ${type}\n    config:\n        host: ${host}`;
    const editRecipe = (value: string) => fireEvent.change(screen.getByLabelText('recipe'), { target: { value } });
    const rename = (value: string) => fireEvent.change(screen.getByLabelText('name'), { target: { value } });

    async function save(buttonTestId = 'save-button') {
        const button = screen.getByTestId(buttonTestId);
        fireEvent.click(button);
        await waitFor(() => expect(button).toBeEnabled());
    }

    function getSubmitted() {
        expect(onSubmit).toHaveBeenCalledTimes(1);
        const [state, options] = onSubmit.mock.calls[0];
        return { state, options, recipe: JSON.parse(state.config.recipe) };
    }

    it.each([
        ['save-button', 'malformed YAML', 'source: {type: mysql'],
        ['save-and-run-button', 'malformed YAML', 'source: {type: mysql'],
        ['save-button', 'an empty recipe', ''],
        ['save-button', 'a missing source type', 'source:\n    config:\n        host: new'],
        ['save-button', 'a different source type', recipeOf('postgres', 'new')],
    ])('blocks %s with a warning for %s', async (buttonTestId, _, recipe) => {
        renderEditor('mysql');
        editRecipe(recipe);
        await save(buttonTestId);

        expect(onSubmit).not.toHaveBeenCalled();
        expect(warningToast).toHaveBeenCalledTimes(1);
    });

    it.each([
        ['save-button', false],
        ['save-and-run-button', true],
    ])('submits the edited recipe through %s', async (buttonTestId, shouldRun) => {
        renderEditor('mysql');
        editRecipe(recipeOf('mysql', 'new'));
        await save(buttonTestId);

        const { recipe, options } = getSubmitted();
        expect(recipe.source.config.host).toBe('new');
        expect(options).toEqual({ shouldRun });
    });

    it.each([
        ['databricks', 'unity-catalog'],
        ['unity-catalog', 'databricks'],
        ['unity-catalog', 'unity-catalog'],
    ])('keeps recipe edits when the source is stored as %s and the recipe says %s', async (storedType, recipeType) => {
        renderEditor(storedType, recipeType);
        editRecipe(recipeOf(recipeType, 'new'));
        await save();

        const { state, recipe } = getSubmitted();
        expect(recipe.source).toEqual({ type: recipeType, config: { host: 'new' } });
        // The structured form is only registered under the canonical type.
        expect(state.type).toBe('databricks');
    });

    it('keeps recipe edits when the source is renamed', async () => {
        renderEditor('mysql');
        editRecipe(recipeOf('mysql', 'new'));
        rename('renamed');

        expect(screen.getByLabelText('recipe')).toHaveValue(recipeOf('mysql', 'new'));
        await save();
        const { state, recipe } = getSubmitted();
        expect(state.name).toBe('renamed');
        expect(recipe.source.config.host).toBe('new');
    });

    it('allows renaming a source whose untouched recipe type differs from the stored type', async () => {
        renderEditor('custom', 'my_package.MySource');
        rename('renamed');
        await save();

        expect(getSubmitted().state).toMatchObject({ name: 'renamed', type: 'custom' });
    });
});
