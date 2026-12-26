import { Checkbox, Text } from '@components';
import React from 'react';
import styled from 'styled-components';

const CheckboxWithHelper = styled.div`
    // compensate checkbox container size
    // see datahub-web-react/src/alchemy-components/components/Checkbox/components.ts -> CheckboxBase for details
    position: relative;
    left: -6px;

    display: flex;
    flex-direction: row;
    gap: 4px;
    align-items: center;
`;

interface Props {
    id?: string;
    checked?: boolean;
    onChange?: (newValue: boolean) => void;
    helper?: string | React.ReactNode;
    disabled?: boolean;
    dataTestId?: string;
}

export function AntdFormCompatibleCheckbox({ id, checked, onChange, helper, disabled, dataTestId }: Props) {
    return (
        <CheckboxWithHelper>
            <Checkbox
                id={id}
                isChecked={checked}
                onCheckboxChange={onChange}
                justifyContent="flex-start"
                isDisabled={disabled}
                size="sm"
                dataTestId={dataTestId}
            />
            {helper && (
                <Text size="sm" color="textSecondary">
                    {helper}
                </Text>
            )}
        </CheckboxWithHelper>
    );
}
