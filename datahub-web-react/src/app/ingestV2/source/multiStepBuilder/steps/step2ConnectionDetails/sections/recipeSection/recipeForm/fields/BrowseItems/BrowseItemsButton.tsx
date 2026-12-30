import { Button, Text } from '@components';
import React, { useContext } from 'react';

import { BrowseConfig } from '@app/ingestV2/source/builder/RecipeForm/common';
import { BrowseItemsModal } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/BrowseItemsModal';
import { ProbeContext } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/ProbeContext';
import { useProbe } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/useProbe';
import { applySelection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/utils';

const LIMIT = 200;

interface Props {
    fieldName: string;
    browse: BrowseConfig;
    getValues: () => string[] | undefined;
    updateFormValues: (values: Record<string, unknown>) => void;
}

/** Fills in a list field from what the source contains, as an alternative to typing the values. */
export function BrowseItemsButton({ fieldName, browse, getValues, updateFormValues }: Props) {
    const probeContext = useContext(ProbeContext);
    const { state, run, reset } = useProbe();

    if (!probeContext) return null;

    const load = () => run(probeContext, browse.command, LIMIT);

    const onConfirm = (selectedIds: Set<string>) => {
        if (state.status !== 'done') return;
        updateFormValues({
            [fieldName]: applySelection(getValues() ?? [], state.report.result ?? [], selectedIds, browse.getValue),
        });
        reset();
    };

    return (
        <>
            <Button variant="text" type="button" size="xs" onClick={load} data-testid={`browse-${fieldName}`}>
                <Text>{browse.buttonLabel}</Text>
            </Button>
            {state.status !== 'idle' && (
                <BrowseItemsModal
                    state={state}
                    browse={browse}
                    executorId={probeContext.executorId}
                    onRetry={load}
                    onConfirm={onConfirm}
                    onCancel={reset}
                />
            )}
        </>
    );
}
