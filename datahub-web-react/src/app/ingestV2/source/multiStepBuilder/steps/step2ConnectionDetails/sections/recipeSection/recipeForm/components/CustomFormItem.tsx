import { Form, FormInstance, FormItemProps, FormRule } from '@components';
import React, { useMemo } from 'react';
import styled from 'styled-components';

import { FieldLabel } from '@app/sharedV2/forms/FieldLabel';

const StyledFormItem = styled(Form.Item)<{ $showError: boolean }>`
    margin-bottom: 0;

    [role='alert'] {
        color: ${(props) => props.theme.colors.textError}; // Color of error message
        display: none;
        ${({ $showError }) => !$showError && 'display: none;'}
    }
`;

// Recipe field configs (shared with the legacy builder) may declare rules as functions of the form,
// e.g. `({ getFieldValue }) => ({ validator })`, to validate against other fields.
export type CustomFormRule = FormRule | ((form: FormInstance) => FormRule);

export interface CustomLabelFormItemProps extends Omit<FormItemProps, 'label' | 'rules'> {
    label?: string;
    tooltip?: React.ReactNode;
    labelHelper?: React.ReactNode;
    showError?: boolean;
    rules?: CustomFormRule[];
}

export const CustomLabelFormItem: React.FC<CustomLabelFormItemProps> = ({
    label,
    tooltip,
    required,
    labelHelper,
    showError = true,
    rules,
    ...formItemProps
}) => {
    const form = Form.useFormInstance();
    const resolvedRules = useMemo(
        () => rules?.map((rule) => (typeof rule === 'function' ? rule(form) : rule)),
        [rules, form],
    );

    return (
        <StyledFormItem
            $showError={showError}
            label={
                label ? (
                    <FieldLabel label={label} required={required} tooltip={tooltip} labelHelper={labelHelper} />
                ) : undefined
            }
            {...formItemProps}
            rules={resolvedRules}
            // FieldLabel renders the required mark
            required={false}
        />
    );
};

const ListErrorsItem = styled(Form.Item)`
    margin-bottom: 0;

    /* Only takes up space (e.g. a flex gap) while there is an error to show */
    &:not(:has([role='alert'])) {
        display: none;
    }

    [role='alert'] {
        margin-top: 5px;
    }
`;

interface FormListErrorsProps {
    name: string;
    rules?: CustomFormRule[] | null;
}

/** Validates a `Form.List` value as a whole with `rules` and shows the resulting errors. */
export function FormListErrors({ name, rules }: FormListErrorsProps) {
    const form = Form.useFormInstance();
    const resolvedRules = useMemo(
        () => rules?.map((rule) => (typeof rule === 'function' ? rule(form) : rule)),
        [rules, form],
    );
    if (!resolvedRules?.length) return null;
    return <ListErrorsItem name={name} rules={resolvedRules} validateOnChange={false} />;
}
