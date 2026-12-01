import { Info } from '@phosphor-icons/react/dist/csr/Info';
import React, { createContext, useCallback, useContext, useEffect, useMemo, useReducer, useRef } from 'react';

import {
    ControlSlot,
    ExtraText,
    FieldErrors,
    FormElement,
    ItemContainer,
    LabelRow,
    LabelText,
    RequiredMark,
    TooltipIcon,
} from '@components/components/Form/components';
import { FormStore, getIn, pathKey, toPath } from '@components/components/Form/formStore';
import {
    FormInstance,
    FormItemProps,
    FormLayout,
    FormListField,
    FormListProps,
    FormProps,
    FormValues,
    NamePath,
    NamePathPart,
} from '@components/components/Form/types';
import { Tooltip } from '@components/components/Tooltip';

const STORES = new WeakMap<FormInstance, FormStore>();

function storeFor(instance: FormInstance): FormStore {
    const store = STORES.get(instance);
    if (!store) throw new Error('Form instance was not created by useForm');
    return store;
}

function createForm(): FormInstance {
    const store = new FormStore();
    STORES.set(store.instance, store);
    return store.instance;
}

type FormContextValue = {
    form: FormInstance;
    layout: FormLayout;
    hideRequiredMark: boolean;
    disabled: boolean;
};

const FormContext = createContext<FormContextValue | null>(null);

// Path prefix for fields rendered inside a Form.List row.
const ListPrefixContext = createContext<NamePathPart[]>([]);

function useFormContext(): FormContextValue {
    const context = useContext(FormContext);
    if (!context) throw new Error('Form.Item and Form.List must be rendered inside a Form');
    return context;
}

// Re-renders the caller whenever `select` returns a different value after a store change.
function useStoreSelector<T>(store: FormStore, select: () => T): T {
    const [, forceRender] = useReducer((count: number) => count + 1, 0);
    const selectRef = useRef(select);
    selectRef.current = select;
    const lastRef = useRef(select());
    lastRef.current = select();

    useEffect(() => {
        const check = () => {
            const next = selectRef.current();
            if (!Object.is(next, lastRef.current)) {
                lastRef.current = next;
                forceRender();
            }
        };
        const unsubscribe = store.subscribe(check);
        // Values can change between render and subscribing (e.g. a child Form applying
        // initialValues, or a field registering its initialValue); catch up once.
        check();
        return unsubscribe;
    }, [store]);
    return lastRef.current;
}

/** Creates a form instance to pass to `<Form form={...}>` (or reuses `form` when given). */
export function useForm(form?: FormInstance): [FormInstance] {
    const ref = useRef<FormInstance>();
    if (!ref.current) ref.current = form ?? createForm();
    return [ref.current];
}

/** The instance of the nearest enclosing `<Form>`. */
export function useFormInstance(): FormInstance {
    return useFormContext().form;
}

/** Current value at `name`, re-rendering when it changes. Pass `form` when called outside the `<Form>`. */
export function useWatch(name: NamePath | undefined, form?: FormInstance): any {
    const context = useContext(FormContext);
    const instance = form ?? context?.form;
    if (!instance) throw new Error('useWatch needs a form instance outside a Form');
    const store = storeFor(instance);
    return useStoreSelector(store, () =>
        name === undefined ? store.getValues() : getIn(store.getValues(), toPath(name)),
    );
}

// Reads a value from a change event, or passes plain values (alchemy inputs) through.
function defaultGetValueFromEvent(...args: any[]) {
    const [first] = args;
    if (first && typeof first === 'object' && 'target' in first && first.target) {
        const target = first.target as HTMLInputElement;
        return target.type === 'checkbox' ? target.checked : target.value;
    }
    return first;
}

function FormRoot({
    form,
    initialValues,
    layout = 'vertical',
    onValuesChange,
    onFieldsChange,
    onFinish,
    onFinishFailed,
    hideRequiredMark = false,
    disabled = false,
    className,
    style,
    children,
    dataTestId,
    id,
    autoComplete,
    onKeyDown,
    onKeyPress,
}: FormProps) {
    const [instance] = useForm(form);
    const store = storeFor(instance);
    // Apply initial values synchronously so this render's fields see them, and remember whether
    // to tell watchers that rendered earlier (e.g. useWatch in a parent) once mounted.
    const appliedInitialValuesRef = useRef<boolean | null>(null);
    if (appliedInitialValuesRef.current === null) {
        appliedInitialValuesRef.current = store.initialize(initialValues);
    }
    useEffect(() => {
        if (appliedInitialValuesRef.current) store.refresh();
    }, [store]);
    store.setCallbacks({ onValuesChange, onFieldsChange, onFinish, onFinishFailed });

    const context = useMemo(
        () => ({ form: instance, layout, hideRequiredMark, disabled }),
        [instance, layout, hideRequiredMark, disabled],
    );

    return (
        <FormContext.Provider value={context}>
            <FormElement
                id={id}
                autoComplete={autoComplete}
                onKeyDown={onKeyDown}
                onKeyPress={onKeyPress}
                className={className}
                style={style}
                $layout={layout}
                data-testid={dataTestId}
                noValidate
                onSubmit={(event) => {
                    event.preventDefault();
                    instance.submit();
                }}
            >
                {children}
            </FormElement>
        </FormContext.Provider>
    );
}

function FormItem({
    name,
    label,
    rules,
    required,
    help,
    extra,
    tooltip,
    initialValue,
    valuePropName = 'value',
    trigger = 'onChange',
    getValueFromEvent,
    normalize,
    validateOnChange = true,
    noStyle = false,
    className,
    style,
    children,
    dataTestId,
}: FormItemProps) {
    const { form, layout, hideRequiredMark, disabled } = useFormContext();
    const store = storeFor(form);
    const prefix = useContext(ListPrefixContext);
    const path = useMemo(() => (name === undefined ? undefined : [...prefix, ...toPath(name)]), [prefix, name]);
    const key = path ? pathKey(path) : undefined;

    const rulesRef = useRef(rules ?? []);
    rulesRef.current = rules ?? [];

    useEffect(() => {
        if (!path) return undefined;
        return store.registerField({ name: path, getRules: () => rulesRef.current, initialValue });
        // Registration follows the field's path; rules are read through the ref.
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [store, key]);

    const value = useStoreSelector(store, () => (path ? getIn(store.getValues(), path) : undefined));
    const errors = useStoreSelector(store, () => (path ? store.getErrors(path) : []));

    const isRequired = required ?? (rules ?? []).some((rule) => rule.required);
    const showRequiredMark = isRequired && !hideRequiredMark;

    const control = useMemo(() => {
        if (!path || !React.isValidElement(children)) return children;
        const child = children as React.ReactElement;
        const originalTrigger = child.props[trigger];
        return React.cloneElement(child, {
            [valuePropName]: value,
            ...(disabled && child.props.disabled === undefined ? { disabled: true } : {}),
            [trigger]: (...args: any[]) => {
                const raw = getValueFromEvent ? getValueFromEvent(...args) : defaultGetValueFromEvent(...args);
                const next = normalize ? normalize(raw, getIn(store.getValues(), path), store.getValues()) : raw;
                store.setValue(path, next, true);
                if (validateOnChange) store.validateField(path);
                originalTrigger?.(...args);
            },
        });
    }, [
        path,
        children,
        trigger,
        valuePropName,
        value,
        disabled,
        getValueFromEvent,
        normalize,
        validateOnChange,
        store,
    ]);

    if (noStyle) return <>{control}</>;

    const errorText = errors.length > 0 ? errors : undefined;
    return (
        <ItemContainer className={className} style={style} $layout={layout} data-testid={dataTestId}>
            {label !== undefined && label !== null && (
                <LabelRow $layout={layout}>
                    <LabelText>{label}</LabelText>
                    {showRequiredMark && <RequiredMark>*</RequiredMark>}
                    {tooltip && (
                        <Tooltip title={tooltip}>
                            <TooltipIcon>
                                <Info size={14} />
                            </TooltipIcon>
                        </Tooltip>
                    )}
                </LabelRow>
            )}
            <ControlSlot>
                {control}
                {help !== undefined && help !== null ? (
                    <ExtraText>{help}</ExtraText>
                ) : (
                    errorText && <FieldErrors role="alert">{errorText.join(' ')}</FieldErrors>
                )}
                {extra && <ExtraText>{extra}</ExtraText>}
            </ControlSlot>
        </ItemContainer>
    );
}

function FormList({ name, initialValue, children }: FormListProps) {
    const { form } = useFormContext();
    const store = storeFor(form);
    const prefix = useContext(ListPrefixContext);
    const path = useMemo(() => [...prefix, ...toPath(name)], [prefix, name]);

    useEffect(() => {
        if (initialValue !== undefined && getIn(store.getValues(), path) === undefined) {
            store.setValue(path, initialValue, false);
        }
        // Only seeds the list once, on mount.
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, []);

    const items: any[] = useStoreSelector(store, () => getIn(store.getValues(), path) ?? []);

    // Stable keys per row so React keeps row state when rows are added or removed.
    const keysRef = useRef<number[]>([]);
    const nextKeyRef = useRef(0);
    while (keysRef.current.length < items.length) {
        keysRef.current.push(nextKeyRef.current);
        nextKeyRef.current += 1;
    }
    keysRef.current.length = items.length;

    const current = useCallback((): any[] => getIn(store.getValues(), path) ?? [], [store, path]);

    const operations = useMemo(
        () => ({
            add: (defaultValue?: any, insertIndex?: number) => {
                const list = [...current()];
                const index = insertIndex ?? list.length;
                list.splice(index, 0, defaultValue);
                keysRef.current.splice(index, 0, nextKeyRef.current);
                nextKeyRef.current += 1;
                store.setValue(path, list, true);
            },
            remove: (index: number | number[]) => {
                const indexes = new Set(Array.isArray(index) ? index : [index]);
                keysRef.current = keysRef.current.filter((_, i) => !indexes.has(i));
                store.clearUnder(path);
                store.setValue(
                    path,
                    current().filter((_, i) => !indexes.has(i)),
                    true,
                );
            },
            move: (from: number, to: number) => {
                const list = [...current()];
                const [moved] = list.splice(from, 1);
                list.splice(to, 0, moved);
                const [movedKey] = keysRef.current.splice(from, 1);
                keysRef.current.splice(to, 0, movedKey);
                store.setValue(path, list, true);
            },
        }),
        [current, path, store],
    );

    const fields: FormListField[] = items.map((_, index) => ({ key: keysRef.current[index], name: index }));

    return <ListPrefixContext.Provider value={path}>{children(fields, operations)}</ListPrefixContext.Provider>;
}

// Re-renders `children(form)` whenever any value changes; for sections that depend on other fields.
function FormDependent({ children }: { children: (form: FormInstance) => React.ReactNode }) {
    const { form } = useFormContext();
    const store = storeFor(form);
    useStoreSelector(store, () => store.getValues());
    return <>{children(form)}</>;
}

/**
 * Form layout and state without antd: `Form.Item` wires a child control to a named value with
 * label, required mark, validation rules and error text; `Form.List` manages arrays of fields.
 * Controls that do not use `value`/`onChange` (e.g. alchemy `Input` uses `setValue`) set
 * `trigger` and `valuePropName` on the item.
 */
export const Form = Object.assign(FormRoot, {
    Item: FormItem,
    List: FormList,
    Dependent: FormDependent,
    useForm,
    useWatch,
    useFormInstance,
});

export type { FormInstance, FormValues };
