import {
    FieldData,
    FieldError,
    FormInstance,
    FormRule,
    FormValues,
    NamePath,
    NamePathPart,
    ValidateErrorInfo,
} from '@components/components/Form/types';

type FieldEntry = {
    name: NamePathPart[];
    getRules: () => FormRule[];
    initialValue?: any;
};

type Callbacks = {
    onValuesChange?: (changedValues: FormValues, allValues: FormValues) => void;
    onFieldsChange?: (changedFields: FieldData[], allFields: FieldData[]) => void;
    onFinish?: (values: FormValues) => void;
    onFinishFailed?: (errorInfo: ValidateErrorInfo) => void;
};

type Listener = () => void;

export const toPath = (name: NamePath): NamePathPart[] => (Array.isArray(name) ? name : [name]);

export const pathKey = (name: NamePath): string => JSON.stringify(toPath(name));

export function getIn(source: any, path: NamePathPart[]): any {
    return path.reduce((current, part) => (current == null ? undefined : current[part]), source);
}

// Returns a copy of `source` with `value` at `path`, copying only the containers along the path.
export function setIn(source: any, path: NamePathPart[], value: any): any {
    if (path.length === 0) return value;
    const [head, ...rest] = path;
    const container = source ?? (typeof head === 'number' ? [] : {});
    const copy = Array.isArray(container) ? [...container] : { ...container };
    copy[head] = setIn(container[head], rest, value);
    return copy;
}

// Whether `prefix` is `path` or one of its ancestors.
const isPrefix = (prefix: NamePathPart[], path: NamePathPart[]) =>
    prefix.length <= path.length && prefix.every((part, index) => part === path[index]);

const isEmpty = (value: any) =>
    value === undefined || value === null || value === '' || (Array.isArray(value) && value.length === 0);

const EMAIL_PATTERN = /^[^\s@]+@[^\s@]+\.[^\s@]+$/;
const URL_PATTERN = /^[a-z][a-z\d+\-.]*:\/\/\S+$/i;

function measure(value: any): number | undefined {
    if (typeof value === 'number') return value;
    if (typeof value === 'string' || Array.isArray(value)) return value.length;
    return undefined;
}

async function checkRule(rule: FormRule, value: any): Promise<string | null> {
    const fail = (fallback: string) => (typeof rule.message === 'string' ? rule.message : fallback);

    const isBlank = rule.whitespace && typeof value === 'string' && value !== '' && value.trim() === '';
    if (rule.required && (isEmpty(value) || isBlank)) return fail('This field is required');
    if (isBlank) return fail('This field cannot be blank');
    if (!isEmpty(value)) {
        const size = measure(value);
        if (rule.len !== undefined && size !== undefined && size !== rule.len) return fail(`Must be ${rule.len}`);
        if (rule.min !== undefined && size !== undefined && size < rule.min)
            return fail(`Must be at least ${rule.min}`);
        if (rule.max !== undefined && size !== undefined && size > rule.max) return fail(`Must be at most ${rule.max}`);
        if (rule.pattern && typeof value === 'string' && !rule.pattern.test(value)) return fail('Invalid format');
        if (rule.type === 'email' && !EMAIL_PATTERN.test(String(value))) return fail('Enter a valid email');
        if (rule.type === 'url' && !URL_PATTERN.test(String(value))) return fail('Enter a valid URL');
        if (rule.type === 'number' && Number.isNaN(Number(value))) return fail('Enter a number');
        if (rule.type === 'array' && !Array.isArray(value)) return fail('Invalid value');
    }
    if (rule.validator) {
        try {
            await rule.validator(rule, value);
        } catch (error) {
            if (typeof error === 'string') return error;
            if (error instanceof Error && error.message) return error.message;
            return fail('Invalid value');
        }
    }
    return null;
}

/**
 * The state behind one `<Form>`: values, field registrations, errors and touched state,
 * plus subscriptions so each field re-renders only when its own value or error changes.
 */
export class FormStore {
    private values: FormValues = {};

    private initialValues: FormValues = {};

    private fields = new Map<string, FieldEntry>();

    private errors = new Map<string, string[]>();

    private touched = new Set<string>();

    private listeners = new Set<Listener>();

    private callbacks: Callbacks = {};

    readonly instance: FormInstance;

    constructor() {
        this.instance = {
            getFieldValue: (name) => getIn(this.values, toPath(name)),
            getFieldsValue: (names) => this.getFieldsValue(names),
            setFieldValue: (name, value) => this.setValue(toPath(name), value, false),
            setFieldsValue: (values) => this.setFieldsValue(values),
            setFields: (fields) => this.setFields(fields),
            resetFields: (names) => this.resetFields(names),
            validateFields: (names) => this.validateFields(names),
            getFieldError: (name) => this.errors.get(pathKey(name)) ?? [],
            getFieldsError: (names) => this.getFieldsError(names),
            isFieldTouched: (name) => this.touched.has(pathKey(name)),
            isFieldsTouched: (names) =>
                names ? names.some((name) => this.touched.has(pathKey(name))) : this.touched.size > 0,
            submit: () => {
                this.submit();
            },
        };
    }

    setCallbacks(callbacks: Callbacks) {
        this.callbacks = callbacks;
    }

    // Applies `initialValues` once, the first time a <Form> mounts with this store.
    // Applies `initialValues` the first time each <Form> using this store mounts. Several forms can
    // share one instance; later forms only fill in values that are still unset. Returns whether
    // anything was applied, so the form can tell watchers that rendered before it to re-read.
    initialize(initialValues: FormValues | undefined): boolean {
        if (!initialValues) return false;
        let applied = false;
        Object.entries(initialValues).forEach(([name, value]) => {
            if (this.values[name] === undefined) {
                this.values = { ...this.values, [name]: value };
                applied = true;
            }
            if (this.initialValues[name] === undefined) {
                this.initialValues = { ...this.initialValues, [name]: value };
            }
        });
        return applied;
    }

    /** Re-run every subscriber's selector, e.g. after values were set during render. */
    refresh() {
        this.notify();
    }

    subscribe(listener: Listener): () => void {
        this.listeners.add(listener);
        return () => {
            this.listeners.delete(listener);
        };
    }

    registerField(entry: FieldEntry): () => void {
        const key = pathKey(entry.name);
        this.fields.set(key, entry);
        if (entry.initialValue !== undefined && getIn(this.values, entry.name) === undefined) {
            this.values = setIn(this.values, entry.name, entry.initialValue);
            this.initialValues = setIn(this.initialValues, entry.name, entry.initialValue);
            // Fields register in an effect, after watchers first read the value; let them re-read it.
            this.notify();
        }
        return () => {
            if (this.fields.get(key) === entry) this.fields.delete(key);
        };
    }

    getValues(): FormValues {
        return this.values;
    }

    getErrors(name: NamePathPart[]): string[] {
        return this.errors.get(pathKey(name)) ?? [];
    }

    // Called by a field's control: stores the value, marks it touched, and reports the change.
    setValue(name: NamePathPart[], value: any, fromUser: boolean) {
        this.values = setIn(this.values, name, value);
        if (fromUser) {
            this.touched.add(pathKey(name));
            this.callbacks.onValuesChange?.(setIn({}, name, value), this.values);
        }
        this.notify();
        if (fromUser) this.reportFieldsChange([name]);
    }

    async validateField(name: NamePathPart[]): Promise<string[]> {
        const entry = this.fields.get(pathKey(name));
        const rules = entry?.getRules() ?? [];
        const value = getIn(this.values, name);
        const results = await Promise.all(rules.map((rule) => checkRule(rule, value)));
        const fieldErrors = results.filter((error): error is string => error !== null);
        this.setErrors(name, fieldErrors);
        return fieldErrors;
    }

    private getFieldsValue(names?: NamePath[] | true): FormValues {
        if (!names || names === true) return this.values;
        return names.reduce<FormValues>((result, name) => {
            const path = toPath(name);
            return setIn(result, path, getIn(this.values, path));
        }, {});
    }

    private setFieldsValue(values: FormValues) {
        this.values = { ...this.values, ...values };
        this.notify();
    }

    private setFields(fields: FieldData[]) {
        fields.forEach((field) => {
            const key = pathKey(field.name);
            if ('value' in field) this.values = setIn(this.values, field.name, field.value);
            if (field.errors) this.errors.set(key, field.errors);
            if (field.touched === true) this.touched.add(key);
            if (field.touched === false) this.touched.delete(key);
        });
        this.notify();
    }

    private resetFields(names?: NamePath[]) {
        if (!names) {
            this.values = { ...this.initialValues };
            this.errors.clear();
            this.touched.clear();
        } else {
            names.forEach((name) => {
                const path = toPath(name);
                this.values = setIn(this.values, path, getIn(this.initialValues, path));
                this.errors.delete(pathKey(path));
                this.touched.delete(pathKey(path));
            });
        }
        this.notify();
    }

    private async validateFields(names?: NamePath[]): Promise<FormValues> {
        const targets = names ? names.map(toPath) : Array.from(this.fields.values()).map((entry) => entry.name);
        const results = await Promise.all(
            targets.map(async (name) => ({ name, errors: await this.validateField(name) })),
        );
        const errorFields = results.filter((result) => result.errors.length > 0);
        if (errorFields.length > 0) {
            const errorInfo: ValidateErrorInfo = { values: this.values, errorFields };
            return Promise.reject(errorInfo);
        }
        return this.values;
    }

    private getFieldsError(names?: NamePath[]): FieldError[] {
        const targets = names ? names.map(toPath) : Array.from(this.fields.values()).map((entry) => entry.name);
        return targets.map((name) => ({ name, errors: this.getErrors(name) }));
    }

    private async submit() {
        try {
            const values = await this.validateFields();
            this.callbacks.onFinish?.(values);
        } catch (errorInfo) {
            this.callbacks.onFinishFailed?.(errorInfo as ValidateErrorInfo);
        }
    }

    private setErrors(name: NamePathPart[], fieldErrors: string[]) {
        const key = pathKey(name);
        const previous = this.errors.get(key) ?? [];
        if (previous.length === 0 && fieldErrors.length === 0) return;
        this.errors.set(key, fieldErrors);
        this.notify();
        this.reportFieldsChange([name]);
    }

    private reportFieldsChange(changedNames: NamePathPart[][]) {
        if (!this.callbacks.onFieldsChange) return;
        const toFieldData = (name: NamePathPart[]): FieldData => ({
            name,
            value: getIn(this.values, name),
            errors: this.getErrors(name),
            touched: this.touched.has(pathKey(name)),
        });
        const allFields = Array.from(this.fields.values()).map((entry) => toFieldData(entry.name));
        this.callbacks.onFieldsChange(changedNames.map(toFieldData), allFields);
    }

    private notify() {
        this.listeners.forEach((listener) => listener());
    }

    // Removes list entries' registrations and errors under `prefix` (used when Form.List removes a row).
    clearUnder(prefix: NamePathPart[]) {
        Array.from(this.errors.keys()).forEach((key) => {
            if (isPrefix(prefix, JSON.parse(key))) this.errors.delete(key);
        });
    }
}
