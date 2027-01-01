import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import { RecipeSection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/RecipeSection';
import { MultiStepSourceBuilderState } from '@app/ingestV2/source/multiStepBuilder/types';
import CustomThemeProvider from '@src/CustomThemeProvider';

vi.mock('@app/ingestV2/shared/hooks/useCapabilitySummary', () => ({
    useCapabilitySummary: () => ({ getConnectorsWithTestConnection: () => new Set(['teradata']) }),
}));
vi.mock('@app/ingestV2/source/builder/RecipeForm/TestConnection/TestConnectionButton', () => ({
    default: () => <button type="button">Test Connection</button>,
}));
vi.mock('@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/YamlEditor', () => ({
    YamlEditor: () => <div>yaml editor</div>,
}));
vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/RecipeForm',
    () => ({ default: () => <div>recipe form</div> }),
);
const { formState } = vi.hoisted(() => ({ formState: {} as { ingestionSource?: { type: string } } }));
vi.mock('@app/sharedV2/forms/multiStepForm/MultiStepFormContext', () => ({
    useMultiStepContext: () => ({ state: formState }),
}));

function renderSection(type: string, recipeType = type) {
    render(
        <CustomThemeProvider>
            <RecipeSection
                state={{ type } as MultiStepSourceBuilderState}
                displayRecipe={`source:\n    type: ${recipeType}`}
                setStagedRecipe={vi.fn()}
            />
        </CustomThemeProvider>,
    );
}

describe('RecipeSection', () => {
    // Sources without a structured form only get the YAML editor; Test Connection must not depend on the form.
    it('offers Test Connection next to the YAML editor when the source supports it', () => {
        renderSection('teradata');

        expect(screen.getByText('yaml editor')).toBeInTheDocument();
        expect(screen.getByRole('button', { name: 'Test Connection' })).toBeInTheDocument();
    });

    it('shows only the YAML editor when the source does not support Test Connection', () => {
        renderSection('excel');

        expect(screen.getByText('yaml editor')).toBeInTheDocument();
        expect(screen.queryByRole('button', { name: 'Test Connection' })).not.toBeInTheDocument();
    });

    it('switches back to the form when the recipe uses an alias of the stored source type', () => {
        formState.ingestionSource = { type: 'databricks' };
        renderSection('databricks', 'unity-catalog');

        fireEvent.click(screen.getByText('YAML'));
        expect(screen.queryByText('recipe form')).not.toBeInTheDocument();
        fireEvent.click(screen.getByText('Form'));
        expect(screen.getByText('recipe form')).toBeInTheDocument();
    });
});
