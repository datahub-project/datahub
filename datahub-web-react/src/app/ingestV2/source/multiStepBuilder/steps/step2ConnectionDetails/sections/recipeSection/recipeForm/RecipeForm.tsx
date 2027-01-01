import { LegacyForm as Form, LegacyFormInstance as FormInstance, spacing, toast } from '@components';
import i18next from 'i18next';
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import styled from 'styled-components/macro';
import YAML from 'yamljs';

import { RecipeField, setFieldValueOnRecipe } from '@app/ingestV2/source/builder/RecipeForm/common';
import { RECIPE_FIELDS } from '@app/ingestV2/source/builder/RecipeForm/constants';
import { SourceConfig } from '@app/ingestV2/source/builder/types';
import { MAX_FORM_WIDTH } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/constants';
import { FormHeader } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/components/FormHeader';
import { TestConnectionSection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/components/TestConnection/TestConnectionSection';
import { ProbeContext } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/ProbeContext';
import { FormField } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/FormField';
import {
    resolveDynamicOptions,
    writeShownFieldValues,
} from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/utils';
import { getValuesFromRecipe } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/utils';
import { SettingsSection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/sections/SettingsSection';
import { FiltersSection } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/sections/filtersSection/FiltersSection';
import { MultiStepSourceBuilderState } from '@app/ingestV2/source/multiStepBuilder/types';
import { jsonToYaml } from '@app/ingestV2/source/utils';

import { IngestionSource } from '@types';

const GapContainer = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.sm};
`;

const FieldsContainer = styled(GapContainer)`
    max-width: ${MAX_FORM_WIDTH};
`;
const SectionsContainer = styled(GapContainer)``;

function getInitialValues(displayRecipe: string, allFields: RecipeField[]) {
    try {
        return getValuesFromRecipe(displayRecipe, allFields);
    } catch (e) {
        toast.warning(i18next.t('ingestion.sourceBuilder:recipeForm.invalidYaml.error'));
        return {};
    }
}

interface Props {
    state: MultiStepSourceBuilderState;
    displayRecipe: string;
    form: FormInstance<any>;
    runFormValidation: () => void;
    sourceConfigs?: SourceConfig;
    setStagedRecipe: (recipe: string) => void;
    selectedSource?: IngestionSource;
}

function RecipeForm({
    state,
    displayRecipe,
    form,
    runFormValidation,
    sourceConfigs,
    setStagedRecipe,
    selectedSource,
}: Props) {
    const areFormValuesChangedRef = useRef<boolean>(false);
    const areFormValuesInitializedRef = useRef<boolean>(false);

    const formValues = Form.useWatch([], form);

    const { type } = state;
    const version = state.config?.version;
    const recipeFields = RECIPE_FIELDS[type as string];
    const { fields, advancedFields, filterFields } = useMemo(() => {
        return {
            fields: recipeFields.fields.map((field) => resolveDynamicOptions(field, formValues)),
            advancedFields: recipeFields.advancedFields.map((field) => resolveDynamicOptions(field, formValues)),
            filterFields: recipeFields.filterFields.map((field) => resolveDynamicOptions(field, formValues)),
        };
    }, [recipeFields, formValues]);

    const [initialValues, setInitialValues] = useState({});

    // Run validation when fields changed. Required to revalidate hidden/shown fields
    useEffect(() => {
        // Run validation when form values were changed
        if (areFormValuesChangedRef.current) {
            // Run validation on the next tick when the new state of fields is already rendered
            setTimeout(() => runFormValidation(), 0);
        }
    }, [runFormValidation]);

    const allFields = useMemo(
        () => [...fields, ...advancedFields, ...filterFields],
        [fields, advancedFields, filterFields],
    );

    useEffect(() => {
        if (areFormValuesInitializedRef.current) {
            return;
        }
        areFormValuesInitializedRef.current = true;
        const values = getInitialValues(displayRecipe, allFields);
        setInitialValues(values);
        form.setFieldsValue(values);
    }, [allFields, displayRecipe, form]);

    const updateRecipe = useCallback(
        (changedValues: any, allValues: any) => {
            let updatedValues = YAML.parse(displayRecipe);
            Object.keys(changedValues).forEach((fieldName) => {
                const recipeField = allFields.find((f) => f.name === fieldName);
                if (recipeField) {
                    if (recipeField.setValueOnRecipeOverride) {
                        updatedValues = recipeField.setValueOnRecipeOverride(updatedValues, allValues[fieldName]);
                    } else {
                        updatedValues = setFieldValueOnRecipe(
                            updatedValues,
                            allValues[fieldName],
                            recipeField.fieldPath,
                        );
                    }
                }
            });

            // `allValues` can be a single field's value, so unchanged fields come from the form store.
            const storedValues = { ...form.getFieldsValue(true), ...allValues };
            allFields.forEach((recipeField) => {
                if (!recipeField.migrateOnEveryChange || recipeField.name in changedValues) return;
                if (recipeField.setValueOnRecipeOverride) {
                    updatedValues = recipeField.setValueOnRecipeOverride(updatedValues, storedValues[recipeField.name]);
                }
            });

            // Remove hidden fields from the recipe before converting to YAML
            allFields.forEach((recipeField) => {
                if (recipeField.hidden) {
                    updatedValues = setFieldValueOnRecipe(updatedValues, null, recipeField.fieldPath);
                }
            });
            // `allFields` reflects visibility before this change, so fields it shows
            // again were just cleared above; restore them from the form. `allValues`
            // can't be used alone: a select change passes only its own value, and hidden
            // fields are unmounted, so only the full store (`true`) still holds them.
            updatedValues = writeShownFieldValues(updatedValues, allFields, changedValues, storedValues);

            const stagedRecipe = jsonToYaml(JSON.stringify(updatedValues));
            setStagedRecipe(stagedRecipe);
        },
        [displayRecipe, allFields, setStagedRecipe, form],
    );

    const updateFormValues = useCallback(
        (changedValues: any, allValues: any) => {
            areFormValuesChangedRef.current = true;
            updateRecipe(changedValues, allValues);
            runFormValidation();
        },
        [runFormValidation, updateRecipe],
    );

    const setFormValues = useCallback(
        (values: Record<string, unknown>) => {
            // Set the values first: `updateFormValues` validates what the form holds.
            form.setFieldsValue(values);
            updateFormValues(values, values);
        },
        [updateFormValues, form],
    );

    const updateFormValue = useCallback(
        (fieldName, fieldValue) => setFormValues({ [fieldName]: fieldValue }),
        [setFormValues],
    );

    const probeContext = useMemo(
        () => ({
            recipe: displayRecipe,
            version,
            executorId: state.config?.executorId,
            ingestionSourceUrn: state.ingestionSource?.urn,
        }),
        [displayRecipe, version, state.config?.executorId, state.ingestionSource?.urn],
    );

    return (
        <Form layout="vertical" initialValues={initialValues} form={form} onValuesChange={updateFormValues}>
            <SectionsContainer>
                <FormHeader />

                <ProbeContext.Provider value={probeContext}>
                    <FieldsContainer>
                        {fields.map((field) => (
                            <FormField
                                key={field.name}
                                field={field}
                                updateFormValue={updateFormValue}
                                updateFormValues={setFormValues}
                            />
                        ))}
                    </FieldsContainer>
                </ProbeContext.Provider>

                <TestConnectionSection
                    type={type}
                    recipe={displayRecipe}
                    sourceConfigs={sourceConfigs}
                    version={version}
                    selectedSource={selectedSource}
                />

                <FiltersSection fields={filterFields} updateRecipe={updateRecipe} recipe={displayRecipe} />

                <SettingsSection
                    settingsFields={advancedFields}
                    updateFormValue={updateFormValue}
                    updateFormValues={setFormValues}
                />
            </SectionsContainer>
        </Form>
    );
}

export default RecipeForm;
