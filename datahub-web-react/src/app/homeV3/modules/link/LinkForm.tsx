import { Form, FormInstance, Input, TextArea } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import { LinkModuleParams } from '@types';

interface Props {
    form: FormInstance;
    formValues?: LinkModuleParams;
}

const URL_PLACEHOLDER = 'https://www.datahub.com';

export default function LinkForm({ form, formValues }: Props) {
    const { t } = useTranslation('modules');
    return (
        <Form form={form} initialValues={formValues}>
            {/* initialValue on each item too: the instance is shared with ModuleDetailsForm, whose Form initializes the store first */}
            <Form.Item
                name="linkUrl"
                initialValue={formValues?.linkUrl}
                trigger="setValue"
                rules={[
                    {
                        required: true,
                        message: t('link.urlValidation'),
                    },
                    {
                        type: 'url',
                        message: t('link.urlValidationInvalid'),
                    },
                ]}
            >
                <Input label={t('link.urlLabel')} placeholder={URL_PLACEHOLDER} isRequired inputTestId="link-url" />
            </Form.Item>
            <Form.Item
                name="imageUrl"
                initialValue={formValues?.imageUrl ?? undefined}
                trigger="setValue"
                rules={[
                    {
                        type: 'url',
                        message: t('link.imageUrlValidation'),
                    },
                ]}
            >
                <Input label={t('link.imageUrlLabel')} placeholder={t('link.imageUrlPlaceholder')} />
            </Form.Item>
            <Form.Item name="description" initialValue={formValues?.description ?? undefined}>
                <TextArea label={t('link.descriptionLabel')} placeholder={t('link.descriptionPlaceholder')} />
            </Form.Item>
        </Form>
    );
}
