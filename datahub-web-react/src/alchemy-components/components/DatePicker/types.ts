import { DatePickerVariant } from '@components/components/DatePicker/constants';

import AntdDatePicker from '@utils/DayjsDatePicker';
import type { Dayjs } from '@utils/dayjs';

export type DatePickerProps = {
    value?: DatePickerValue;
    onChange?: (value: DatePickerValue) => void;
    disabled?: boolean;
    disabledDate?: (value: DatePickerValue) => boolean;
    variant?: DatePickerVariant;
    placeholder?: string;
    'data-testid'?: string;
    label?: string;
    showTime?: boolean | Record<string, any>;
    format?: string;
    /** Shows an X in the input that clears a picked date, as Select's showClear does. */
    showClear?: boolean;
};

type DatePickerState = {
    open?: boolean;
    value?: DatePickerValue;
    setValue?: React.Dispatch<React.SetStateAction<DatePickerValue>>;
};

export type ExtendedInputRenderProps = React.InputHTMLAttributes<HTMLInputElement> & {
    datePickerProps: DatePickerProps;
    datePickerState: DatePickerState;
};

type AntdDatePickerProps = React.ComponentProps<typeof AntdDatePicker>;

export type DatePickerValue = Dayjs | null | undefined;

export type VariantProps = Omit<AntdDatePickerProps, 'inputRender'> & {
    inputRender?: (props: ExtendedInputRenderProps) => React.ReactNode;
    $noDefaultPaddings?: boolean;
};
