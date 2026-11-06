import { Form, Input, spacing } from '@components';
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
    margin-bottom: 16px;
    display: flex;
    flex-direction: column;
    gap: ${spacing.sm};
`;

const ListItemWrapper = styled.div`
    display: flex;
    flex-direction: row;
    gap: ${spacing.sm};
    align-items: center;
    width: 100%;
`;

export function ListField({ field }: CommonFieldProps) {
    return (
        <ListWrapper>
            <FieldLabel label={field.label} required={field.required} />

            <Form.List name={field.name}>
                {(fields, { add, remove }) => (
                    <>
                        {fields.map((item) => (
                            <ListItemWrapper key={item.key}>
                                <RecipeFormItem name={item.name} initialValue="" noStyle>
                                    <Input placeholder={field.placeholder} style={{ width: '100%' }} />
                                </RecipeFormItem>
                                <RemoveIcon onClick={() => remove(item.name)} />
                            </ListItemWrapper>
                        ))}

                        <AddItemButton onClick={() => add()} text={field.buttonLabel} />
                    </>
                )}
            </Form.List>

            <FormListErrors name={field.name} rules={field.rules} />
            {field.helper && <HelperText text={field.helper} />}
        </ListWrapper>
    );
}
