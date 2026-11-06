import { Form, Input } from '@components';
import React from 'react';
import styled from 'styled-components/macro';

import { FormListErrors } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/components/CustomFormItem';
import { RecipeFormItem } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/RecipeFormItem';
import { AddItemButton } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/shared/AddItemButton';
import { HelperText } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/shared/HelperText';
import { RemoveIcon } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/shared/RemoveIcon';
import { CommonFieldProps } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/types';
import { FieldLabel } from '@app/sharedV2/forms/FieldLabel';

const ListWrapper = styled.div`
    display: flex;
    flex-direction: column;
    gap: 8px;
`;

const SectionWrapper = styled.div`
    align-items: center;
    display: flex;
    padding: 8px 0 8px 12px;
    &:hover {
        background-color: ${(props) => props.theme.colors.bgHover};
    }
`;

const FieldsWrapper = styled.div`
    flex: 1;
`;

const StyledRemoveIcon = styled(RemoveIcon)`
    margin: 0 10px;
`;

export function DictField({ field }: CommonFieldProps) {
    const helper = field.helper ?? field.tooltip;
    return (
        <ListWrapper>
            <FieldLabel label={field.label} />
            <Form.List name={field.name}>
                {(fields, { add, remove }) => (
                    <>
                        {fields.map(({ key, name }) => (
                            <SectionWrapper key={key}>
                                <FieldsWrapper>
                                    {field.keyField && (
                                        <RecipeFormItem
                                            recipeField={field.keyField}
                                            name={[name, field.keyField.name]}
                                            initialValue=""
                                            showHelperText
                                        >
                                            <Input placeholder={field.keyField.placeholder} />
                                        </RecipeFormItem>
                                    )}
                                    {field.fields?.map((f) => (
                                        <RecipeFormItem
                                            recipeField={f}
                                            name={[name, f.name]}
                                            initialValue=""
                                            showHelperText
                                        >
                                            <Input placeholder={f.placeholder} />
                                        </RecipeFormItem>
                                    ))}
                                </FieldsWrapper>
                                <StyledRemoveIcon onClick={() => remove(name)} />
                            </SectionWrapper>
                        ))}

                        <AddItemButton onClick={() => add()} text={field.buttonLabel} />
                    </>
                )}
            </Form.List>
            <FormListErrors name={field.name} rules={field.rules} />
            {helper && <HelperText text={helper} />}
        </ListWrapper>
    );
}
