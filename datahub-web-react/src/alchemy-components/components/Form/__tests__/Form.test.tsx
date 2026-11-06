import { act, fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it, vi } from 'vitest';

import { Form, useForm, useWatch } from '@components/components/Form/Form';
import { FormInstance } from '@components/components/Form/types';

import themeV2 from '@conf/theme/themeV2';

const withTheme = (node: React.ReactNode) => <ThemeProvider theme={themeV2}>{node}</ThemeProvider>;

// A minimal control with the alchemy Input calling convention (`value` + `setValue`).
const TextControl = ({ value, setValue }: { value?: string; setValue?: (value: string) => void }) => (
    <input aria-label="name" value={value ?? ''} onChange={(event) => setValue?.(event.target.value)} />
);

function renderForm(props: Partial<React.ComponentProps<typeof Form>> = {}, onReady?: (form: FormInstance) => void) {
    const Harness = () => {
        const [form] = useForm();
        onReady?.(form);
        return (
            <Form form={form} {...props}>
                <Form.Item
                    name="name"
                    label="Name"
                    rules={[{ required: true, message: 'Name is required' }]}
                    trigger="setValue"
                >
                    <TextControl />
                </Form.Item>
            </Form>
        );
    };
    return render(withTheme(<Harness />));
}

describe('Form', () => {
    it('stores typed values and reports them through onValuesChange', () => {
        const onValuesChange = vi.fn();
        let form: FormInstance | undefined;
        renderForm({ onValuesChange }, (instance) => {
            form = instance;
        });

        fireEvent.change(screen.getByLabelText('name'), { target: { value: 'orders' } });

        expect(form?.getFieldValue('name')).toBe('orders');
        expect(onValuesChange).toHaveBeenCalledWith({ name: 'orders' }, { name: 'orders' });
    });

    it('rejects validateFields with the failing rule and shows its message', async () => {
        let form: FormInstance | undefined;
        renderForm({}, (instance) => {
            form = instance;
        });

        await act(async () => {
            await expect(form?.validateFields()).rejects.toMatchObject({
                errorFields: [{ name: ['name'], errors: ['Name is required'] }],
            });
        });
        expect(screen.getByRole('alert')).toHaveTextContent('Name is required');
    });

    it('resolves validateFields once the field is valid, and shows the required mark', async () => {
        let form: FormInstance | undefined;
        renderForm({ initialValues: { name: 'orders' } }, (instance) => {
            form = instance;
        });

        expect(screen.getByText('*')).toBeInTheDocument();
        await act(async () => {
            await expect(form?.validateFields()).resolves.toEqual({ name: 'orders' });
        });
    });

    it('resetFields restores initial values', () => {
        let form: FormInstance | undefined;
        renderForm({ initialValues: { name: 'orders' } }, (instance) => {
            form = instance;
        });

        fireEvent.change(screen.getByLabelText('name'), { target: { value: 'changed' } });
        act(() => form?.resetFields());

        expect(screen.getByLabelText('name')).toHaveValue('orders');
    });

    it('useWatch re-renders with the latest value', () => {
        const Watcher = () => {
            const name = useWatch('name');
            return <span data-testid="watched">{name}</span>;
        };
        render(
            withTheme(
                <Form>
                    <Form.Item name="name" trigger="setValue">
                        <TextControl />
                    </Form.Item>
                    <Watcher />
                </Form>,
            ),
        );

        fireEvent.change(screen.getByLabelText('name'), { target: { value: 'events' } });

        expect(screen.getByTestId('watched')).toHaveTextContent('events');
    });

    it('useWatch sees a field initialValue registered after the first render', () => {
        const Watcher = () => {
            const name = useWatch('name');
            return <span data-testid="watched">{name}</span>;
        };
        render(
            withTheme(
                <Form>
                    <Watcher />
                    <Form.Item name="name" initialValue="seeded" trigger="setValue">
                        <TextControl />
                    </Form.Item>
                </Form>,
            ),
        );

        expect(screen.getByTestId('watched')).toHaveTextContent('seeded');
    });

    it('useWatch in a parent sees initialValues applied by a child Form', () => {
        const Parent = () => {
            const [form] = useForm();
            const name = useWatch('name', form);
            return (
                <>
                    <span data-testid="watched">{name}</span>
                    <Form form={form} initialValues={{ name: 'orders' }}>
                        <Form.Item name="name" trigger="setValue">
                            <TextControl />
                        </Form.Item>
                    </Form>
                </>
            );
        };
        render(withTheme(<Parent />));

        expect(screen.getByTestId('watched')).toHaveTextContent('orders');
    });

    it('applies initialValues from every Form that shares an instance', () => {
        let form: FormInstance | undefined;
        const Harness = () => {
            const [instance] = useForm();
            form = instance;
            return (
                <>
                    <Form form={instance} initialValues={{ title: 'Links' }} />
                    <Form form={instance} initialValues={{ url: 'https://example.com' }} />
                </>
            );
        };
        render(withTheme(<Harness />));

        expect(form?.getFieldsValue()).toEqual({ title: 'Links', url: 'https://example.com' });
    });

    it('rejects whitespace-only input on optional fields with a whitespace rule', async () => {
        let form: FormInstance | undefined;
        const Harness = () => {
            const [instance] = useForm();
            form = instance;
            return (
                <Form form={instance} initialValues={{ email: '   ' }}>
                    <Form.Item name="email" rules={[{ whitespace: true, message: 'Not blank' }]} trigger="setValue">
                        <TextControl />
                    </Form.Item>
                </Form>
            );
        };
        render(withTheme(<Harness />));

        await act(async () => {
            await expect(form?.validateFields()).rejects.toMatchObject({
                errorFields: [{ name: ['email'], errors: ['Not blank'] }],
            });
        });
    });

    it('passes autoComplete to the form element', () => {
        const { container } = render(withTheme(<Form autoComplete="off" />));

        expect(container.querySelector('form')).toHaveAttribute('autocomplete', 'off');
    });

    it('Form.List adds and removes rows with nested field names', async () => {
        let form: FormInstance | undefined;
        const Harness = () => {
            const [instance] = useForm();
            form = instance;
            return (
                <Form form={instance} initialValues={{ owners: [{ id: 'a' }] }}>
                    <Form.List name="owners">
                        {(fields, { add, remove }) => (
                            <>
                                {fields.map((field) => (
                                    <div key={field.key}>
                                        <Form.Item name={[field.name, 'id']}>
                                            <input aria-label={`owner-${field.name}`} />
                                        </Form.Item>
                                        <button type="button" onClick={() => remove(field.name)}>
                                            remove-{field.name}
                                        </button>
                                    </div>
                                ))}
                                <button type="button" onClick={() => add({ id: '' })}>
                                    add
                                </button>
                            </>
                        )}
                    </Form.List>
                </Form>
            );
        };
        render(withTheme(<Harness />));

        fireEvent.click(screen.getByText('add'));
        fireEvent.change(screen.getByLabelText('owner-1'), { target: { value: 'b' } });
        expect(form?.getFieldValue('owners')).toEqual([{ id: 'a' }, { id: 'b' }]);

        fireEvent.click(screen.getByText('remove-0'));
        await waitFor(() => expect(form?.getFieldValue('owners')).toEqual([{ id: 'b' }]));
        expect(screen.getByLabelText('owner-0')).toHaveValue('b');
    });

    it('calls onFinish with values when the form is submitted and valid', async () => {
        const onFinish = vi.fn();
        const { container } = render(
            withTheme(
                <Form initialValues={{ name: 'orders' }} onFinish={onFinish}>
                    <Form.Item name="name" rules={[{ required: true }]} trigger="setValue">
                        <TextControl />
                    </Form.Item>
                </Form>,
            ),
        );

        fireEvent.submit(container.querySelector('form') as HTMLFormElement);

        await waitFor(() => expect(onFinish).toHaveBeenCalledWith({ name: 'orders' }));
    });
});
