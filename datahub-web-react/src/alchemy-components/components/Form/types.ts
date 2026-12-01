import React from 'react';

export type NamePathPart = string | number;
export type NamePath = NamePathPart | NamePathPart[];
export type FormValues = Record<string, any>;

export type FormRule = {
    required?: boolean;
    message?: React.ReactNode;
    /** Reject values that are only whitespace (with `required`). */
    whitespace?: boolean;
    /** Minimum string/array length, or minimum number. */
    min?: number;
    /** Maximum string/array length, or maximum number. */
    max?: number;
    /** Exact string/array length. */
    len?: number;
    pattern?: RegExp;
    type?: 'string' | 'number' | 'email' | 'url' | 'array';
    /** Custom check. Resolve to pass; reject (or throw) with an Error or string to fail. */
    validator?: (rule: FormRule, value: any) => Promise<void> | void;
};

export type FieldError = {
    name: NamePathPart[];
    errors: string[];
};

export type FieldData = {
    name: NamePathPart[];
    value?: any;
    errors?: string[];
    touched?: boolean;
};

export type ValidateErrorInfo = {
    values: FormValues;
    errorFields: FieldError[];
};

export type FormInstance = {
    getFieldValue: (name: NamePath) => any;
    getFieldsValue: (names?: NamePath[] | true) => FormValues;
    setFieldValue: (name: NamePath, value: any) => void;
    setFieldsValue: (values: FormValues) => void;
    setFields: (fields: FieldData[]) => void;
    resetFields: (names?: NamePath[]) => void;
    /** Resolves with all values, or rejects with `ValidateErrorInfo`. */
    validateFields: (names?: NamePath[]) => Promise<FormValues>;
    getFieldError: (name: NamePath) => string[];
    getFieldsError: (names?: NamePath[]) => FieldError[];
    isFieldTouched: (name: NamePath) => boolean;
    isFieldsTouched: (names?: NamePath[]) => boolean;
    submit: () => void;
};

export type FormLayout = 'vertical' | 'horizontal' | 'inline';

export type FormProps = {
    form?: FormInstance;
    initialValues?: FormValues;
    layout?: FormLayout;
    /** Called with only the changed values, then all values. */
    onValuesChange?: (changedValues: FormValues, allValues: FormValues) => void;
    onFieldsChange?: (changedFields: FieldData[], allFields: FieldData[]) => void;
    onFinish?: (values: FormValues) => void;
    onFinishFailed?: (errorInfo: ValidateErrorInfo) => void;
    /** Hide the red asterisk on required fields. */
    hideRequiredMark?: boolean;
    disabled?: boolean;
    className?: string;
    style?: React.CSSProperties;
    children?: React.ReactNode;
    dataTestId?: string;
    id?: string;
    /** Passed to the <form> element, e.g. `off` to suppress browser autofill. */
    autoComplete?: string;
    onKeyDown?: React.KeyboardEventHandler<HTMLFormElement>;
    onKeyPress?: React.KeyboardEventHandler<HTMLFormElement>;
};

export type FormItemProps = {
    name?: NamePath;
    label?: React.ReactNode;
    rules?: FormRule[];
    /** Show the required asterisk without adding a required rule. */
    required?: boolean;
    /** Text shown under the field instead of its validation error. */
    help?: React.ReactNode;
    /** Secondary text shown under the field. */
    extra?: React.ReactNode;
    tooltip?: React.ReactNode;
    initialValue?: any;
    /** Prop of the child that receives the value. Defaults to `value`. */
    valuePropName?: string;
    /** Prop of the child that reports a change. Defaults to `onChange`. */
    trigger?: string;
    /** Turns the trigger's arguments into the stored value. Defaults to reading `target.value`/`target.checked` from events. */
    getValueFromEvent?: (...args: any[]) => any;
    /** Transforms the value before it is stored. */
    normalize?: (value: any, prevValue: any, allValues: FormValues) => any;
    /** When the trigger fires, validate this field. Defaults to true. */
    validateOnChange?: boolean;
    /** Render only the control, without label, error or spacing. */
    noStyle?: boolean;
    className?: string;
    style?: React.CSSProperties;
    children?: React.ReactNode;
    dataTestId?: string;
};

export type FormListField = {
    key: number;
    name: number;
};

export type FormListOperations = {
    add: (defaultValue?: any, insertIndex?: number) => void;
    remove: (index: number | number[]) => void;
    move: (from: number, to: number) => void;
};

export type FormListProps = {
    name: NamePath;
    initialValue?: any[];
    children: (fields: FormListField[], operations: FormListOperations) => React.ReactNode;
};
