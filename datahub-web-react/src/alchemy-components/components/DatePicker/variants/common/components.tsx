import { Calendar } from '@phosphor-icons/react/dist/csr/Calendar';
import React from 'react';
import { useTranslation } from 'react-i18next';

import { DefaultDatePickerInputProps } from '@components/components/DatePicker/variants/common/types';
import { Input } from '@components/components/Input';

export function DefaultDatePickerInput({ datePickerProps, datePickerState, ...props }: DefaultDatePickerInputProps) {
    const { t } = useTranslation('alchemy');
    const { disabled, showClear } = datePickerProps;
    const onClear =
        showClear && !disabled && datePickerState.setValue
            ? (event?: React.MouseEvent) => {
                  event?.stopPropagation();
                  datePickerState.setValue?.(null);
              }
            : undefined;
    return (
        <Input
            {...props}
            label=""
            value={props.value || ''}
            isDisabled={disabled}
            placeholder={props.placeholder || t('datePicker.placeholder')}
            icon={{ icon: Calendar }}
            onClear={onClear}
            style={{
                cursor: disabled ? 'not-allowed' : 'pointer',
                ...props.style,
            }}
        />
    );
}
