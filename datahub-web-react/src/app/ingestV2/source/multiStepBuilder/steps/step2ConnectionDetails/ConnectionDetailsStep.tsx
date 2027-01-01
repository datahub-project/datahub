import { toast } from '@components';
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import analytics, { EventType } from '@app/analytics';
import { ActorEntity } from '@app/entityV2/shared/utils/actorUtils';
import { CSVInfo } from '@app/ingestV2/source/builder/CSVInfo';
import { LookerWarning } from '@app/ingestV2/source/builder/LookerWarning';
import { getRecipeJson } from '@app/ingestV2/source/builder/RecipeForm/TestConnection/TestConnectionButton';
import { CSV, LOOKER, LOOK_ML } from '@app/ingestV2/source/builder/constants';
import { useIngestionSources } from '@app/ingestV2/source/builder/useIngestionSources';
import { SNOWFLAKE } from '@app/ingestV2/source/conf/snowflake/snowflake';
import {
    INGESTION_TYPE_CHANGED_ERROR,
    INGESTION_TYPE_EMPTY_ERROR,
} from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/constants';
import { AdvancedSection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/AdvancedSection';
import { NameAndOwnersSection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/NameAndOwnersSection';
import { RecipeSection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/RecipeSection';
import { ScheduleSection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/sections/syncScheduleSection/ScheduleSection';
import { IngestionSourceFormStep, MultiStepSourceBuilderState } from '@app/ingestV2/source/multiStepBuilder/types';
import { getPlaceholderRecipe, getSourceConfigs, jsonToYaml, mapSourceTypeAliases } from '@app/ingestV2/source/utils';
import { useMultiStepContext } from '@app/sharedV2/forms/multiStepForm/MultiStepFormContext';
import { SnowflakePasswordAuthDeprecationWarning } from '@app/sharedV2/ingestionSources/SnowflakePasswordAuthDeprecationWarning';

const Container = styled.div`
    display: flex;
    flex-direction: column;
    gap: 12px;
    position: relative;
`;

export function ConnectionDetailsStep() {
    const { t } = useTranslation('ingestion.sourceBuilder');
    const { state, updateState, setCurrentStepCompleted, setCurrentStepUncompleted, setOnNextHandler } =
        useMultiStepContext<MultiStepSourceBuilderState, IngestionSourceFormStep>();
    const [isRecipeStateInitialized, setIsRecipeStateInitialized] = useState<boolean>(false);

    const { ingestionSources } = useIngestionSources();

    const existingRecipeJson = state.ingestionSource?.config?.recipe;
    const existingRecipeYaml = existingRecipeJson && jsonToYaml(existingRecipeJson);
    const existingRecipeFromStateJson = state.config?.recipe;
    const existingRecipeFromStateYaml = existingRecipeFromStateJson && jsonToYaml(existingRecipeFromStateJson);
    const { type } = state;
    const isEditing = !!state.isEditing;
    const sourceConfigs = getSourceConfigs(ingestionSources, type as string);
    const placeholderRecipe = getPlaceholderRecipe(ingestionSources, type);
    const [initialRecipeYml] = useState(existingRecipeFromStateYaml || existingRecipeYaml);
    const [stagedRecipeYml, setStagedRecipeYml] = useState(initialRecipeYml || placeholderRecipe);

    // state.config.recipe is a JSON string; parse it for client-side detection.
    // Only the Snowflake banner consumes parsedRecipe; skip parsing for other source types.
    const parsedRecipe = useMemo(() => {
        if (type !== SNOWFLAKE || !state.config?.recipe) return null;
        try {
            return JSON.parse(state.config.recipe);
        } catch {
            return null;
        }
    }, [state.config?.recipe, type]);

    const analyticsRef = useRef(false);

    const updateRecipe = useCallback(
        (recipe: string, shouldSetIsRecipeValid?: boolean, hideYamlWarnings = false) => {
            const recipeJson = getRecipeJson(recipe, hideYamlWarnings);
            if (!recipeJson) {
                throw Error('Invalid YAML');
            }

            const sourceType = mapSourceTypeAliases(JSON.parse(recipeJson)?.source)?.type;

            if (!sourceType) {
                throw Error(INGESTION_TYPE_EMPTY_ERROR);
            }

            if (!!state.ingestionSource && sourceType !== mapSourceTypeAliases(state.ingestionSource)?.type) {
                throw Error(INGESTION_TYPE_CHANGED_ERROR);
            }

            const newState = {
                ...state,
                config: {
                    ...state.config,
                    recipe: recipeJson,
                },
                type: sourceType,
                ...(shouldSetIsRecipeValid ? { isRecipeValid: true } : {}),
            };
            updateState(newState);
        },
        [updateState, state],
    );

    const updateStagedRecipeAndState = useCallback(
        (recipe: string) => {
            setStagedRecipeYml(recipe);
            try {
                updateRecipe(recipe, false, true);
            } catch (e: unknown) {
                if (e instanceof Error) {
                    console.error(e.message);
                }
            }
        },
        [updateRecipe],
    );

    const displayRecipe = stagedRecipeYml || placeholderRecipe;

    useEffect(() => {
        if (state.name) {
            setCurrentStepCompleted();
            updateState({ isConnectionDetailsValid: true });
        } else {
            setCurrentStepUncompleted();
            updateState({ isConnectionDetailsValid: false });
        }
    }, [updateState, setCurrentStepCompleted, setCurrentStepUncompleted, state.name]);

    useEffect(() => {
        if (analyticsRef.current) return;
        if (state) {
            analyticsRef.current = true;
            analytics.event({
                type: EventType.IngestionEnterConfigurationEvent,
                sourceType: state.type || '',
                sourceUrn: state.ingestionSource?.urn,
                configurationType: state.isEditing ? 'edit_existing' : 'create_new',
            });
        }
    }, [state]);

    const sourceName = useMemo(() => state.name || '', [state.name]);
    const updateSourceName = useCallback(
        (newSourceName: string) => updateState({ name: newSourceName }),
        [updateState],
    );

    const ownerUrns = useMemo(() => state.owners?.map((owner) => owner.urn) ?? [], [state.owners]);
    const updateOwners = useCallback((newOwners: ActorEntity[]) => updateState({ owners: newOwners }), [updateState]);

    const onNextHandler = useCallback(() => {
        // Stored sources can have a type that differs from their recipe's type (e.g. when created through the API).
        // Don't block changes to their other fields while the recipe itself is untouched.
        if (stagedRecipeYml === existingRecipeFromStateYaml) return;

        try {
            updateRecipe(stagedRecipeYml, true);
        } catch (e: unknown) {
            if (e instanceof Error) {
                if (e.message === INGESTION_TYPE_EMPTY_ERROR) {
                    toast.warning(t('multiStep.connection.invalidIngestionType'), { duration: 3 });
                } else if (e.message === INGESTION_TYPE_CHANGED_ERROR) {
                    toast.warning(t('multiStep.connection.cannotChangeSourceType'), { duration: 3 });
                }
            }
            throw e;
        }
    }, [stagedRecipeYml, existingRecipeFromStateYaml, updateRecipe, t]);

    useEffect(() => {
        setOnNextHandler(() => onNextHandler);
        return () => setOnNextHandler(undefined);
    }, [onNextHandler, setOnNextHandler]);

    // Save placeholder recipe to state if there are no any recipe in the state
    useEffect(() => {
        if (!initialRecipeYml && !isRecipeStateInitialized) {
            updateRecipe(placeholderRecipe, true);
            setIsRecipeStateInitialized(true);
        }
    }, [placeholderRecipe, initialRecipeYml, updateRecipe, isRecipeStateInitialized]);

    return (
        <>
            {(type === LOOKER || type === LOOK_ML) && <LookerWarning type={type} />}
            {type === CSV && <CSVInfo />}
            {type === SNOWFLAKE && <SnowflakePasswordAuthDeprecationWarning recipe={parsedRecipe} />}
            <Container>
                <NameAndOwnersSection
                    source={state.ingestionSource}
                    sourceName={sourceName}
                    updateSourceName={updateSourceName}
                    ownerUrns={ownerUrns}
                    updateOwners={updateOwners}
                    isEditing={isEditing}
                />

                <RecipeSection
                    state={state}
                    displayRecipe={displayRecipe}
                    sourceConfigs={sourceConfigs}
                    setStagedRecipe={updateStagedRecipeAndState}
                />

                <ScheduleSection />

                <AdvancedSection state={state} updateState={updateState} />
            </Container>
        </>
    );
}
