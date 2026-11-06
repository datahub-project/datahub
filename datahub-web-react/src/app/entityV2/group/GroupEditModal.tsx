import { Form, Input, Modal, Text, toast } from '@components';
import React, { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';

import { useUpdateCorpGroupPropertiesMutation } from '@graphql/group.generated';

type PropsData = {
    name: string | undefined;
    email: string | undefined;
    slack: string | undefined;
    urn: string | undefined;
};

type Props = {
    canEditGroupName?: boolean;
    visible: boolean;
    onClose: () => void;
    onSave: () => void;
    handleTitleUpdate: (name: string) => void;
    editModalData: PropsData;
    updateName?: (name: string) => void; // TODO: Add name to the update mutation for groups to avoid 2 calls.
};

export default function GroupEditModal({
    canEditGroupName,
    visible,
    onClose,
    onSave,
    editModalData,
    handleTitleUpdate,
    updateName,
}: Props) {
    const { t } = useTranslation('entity.types');
    const { t: tc } = useTranslation('common.actions');
    const { t: tf } = useTranslation('common.feedback');
    const { t: tl } = useTranslation('common.labels');
    const [updateCorpGroupPropertiesMutation] = useUpdateCorpGroupPropertiesMutation();
    const [form] = Form.useForm();

    console.log(updateName); // will used later now to fix lint added in console

    const [saveButtonEnabled, setSaveButtonEnabled] = useState(true);
    const [data, setData] = useState<PropsData>({
        name: editModalData.name,
        slack: editModalData.slack,
        email: editModalData.email,
        urn: editModalData.urn,
    });

    useEffect(() => {
        setData({ ...editModalData });
    }, [editModalData]);

    // save changes function
    const onSaveChanges = () => {
        updateCorpGroupPropertiesMutation({
            variables: {
                urn: editModalData?.urn || '',
                input: {
                    email: data.email,
                    slack: data.slack,
                },
            },
        })
            .then(() => {
                toast.success(tf('changesSaved'), { duration: 3 });
                onSave(); // call the refetch function once save
                // clear the values from edit profile form
                setData({
                    name: '',
                    email: '',
                    slack: '',
                    urn: '',
                });
            })
            .catch((e) => {
                toast.destroy();
                toast.error(t('shared.saveChangesError', { error: e.message || '' }), { duration: 3 });
            });
        handleTitleUpdate(data?.name || '');
        onClose();
    };

    return (
        <Modal
            title={t('shared.editProfileTitle')}
            open={visible}
            onCancel={onClose}
            dataTestId="group-edit-profile-modal"
            buttons={[
                {
                    text: tc('cancel'),
                    variant: 'text',
                    onClick: onClose,
                },
                {
                    text: tc('saveChanges'),
                    onClick: onSaveChanges,
                    variant: 'filled',
                    disabled: saveButtonEnabled,
                    id: 'editGroupButton',
                    buttonDataTestId: 'group-edit-profile-save-button',
                },
            ]}
        >
            <div
                role="presentation"
                onKeyPress={(event) => {
                    if (event.key === 'Enter') {
                        event.preventDefault();
                        onSaveChanges();
                    }
                }}
            >
                <Form
                    form={form}
                    autoComplete="off"
                    initialValues={{ ...editModalData }}
                    layout="vertical"
                    onFieldsChange={() =>
                        setSaveButtonEnabled(form.getFieldsError().some((field) => field.errors.length > 0))
                    }
                >
                    {canEditGroupName && (
                        <Form.Item
                            name="name"
                            trigger="setValue"
                            label={
                                <Text type="span" weight="semiBold">
                                    {tl('name')}
                                </Text>
                            }
                        >
                            <Input
                                inputTestId="group-profile-name-input"
                                value={data.name}
                                setValue={(value) => setData({ ...data, name: value })}
                            />
                        </Form.Item>
                    )}
                    <Form.Item
                        name="email"
                        trigger="setValue"
                        label={
                            <Text type="span" weight="semiBold">
                                {t('shared.emailLabel')}
                            </Text>
                        }
                        rules={[
                            {
                                type: 'email',
                                message: t('shared.invalidEmailError'),
                            },
                            { whitespace: true },
                            { min: 2, max: 50 },
                        ]}
                    >
                        <Input
                            inputTestId="group-profile-email-input"
                            // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) example-value placeholder, intentionally English
                            placeholder="engineering@example.com"
                            value={data.email}
                            setValue={(value) => setData({ ...data, email: value })}
                        />
                    </Form.Item>
                    <Form.Item
                        name="slack"
                        trigger="setValue"
                        label={
                            <Text type="span" weight="semiBold">
                                {t('group.slackChannelLabel')}
                            </Text>
                        }
                        rules={[{ whitespace: true }, { min: 2, max: 50 }]}
                    >
                        <Input
                            inputTestId="group-profile-slack-input"
                            // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) example-value placeholder, intentionally English
                            placeholder="#engineering"
                            value={data.slack}
                            setValue={(value) => setData({ ...data, slack: value })}
                        />
                    </Form.Item>
                </Form>
            </div>
        </Modal>
    );
}
