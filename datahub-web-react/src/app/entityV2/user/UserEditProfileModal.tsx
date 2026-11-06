import { Form, Input, Modal, Text, Tooltip, toast } from '@components';
import { DotsThreeVertical } from '@phosphor-icons/react/dist/csr/DotsThreeVertical';
import React, { useEffect, useState } from 'react';
import { Trans, useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useAppConfig } from '@app/useAppConfig';

import { useUpdateCorpUserPropertiesMutation } from '@graphql/user.generated';

const StyledInput = styled(Input)`
    margin-bottom: 20px;
`;

const StyledText = styled(Text)`
    display: block;
    position: absolute;
    bottom: 11.5rem;
`;

type PropsData = {
    name: string | undefined;
    title: string | undefined;
    image: string | undefined;
    team: string | undefined;
    email: string | undefined;
    slack: string | undefined;
    phone: string | undefined;
    urn: string | undefined;
};

type Props = {
    visible: boolean;
    onClose: () => void;
    onSave: () => void;
    editModalData: PropsData;
};
/** Regex Validations */
const USER_NAME_REGEX = new RegExp('^[a-zA-Z ]*$');
const PHONE_REGEX = new RegExp('^(?=.*[0-9])[- +()0-9]+$');

export default function UserEditProfileModal({ visible, onClose, onSave, editModalData }: Props) {
    const { t } = useTranslation('entity.types');
    const { t: tc } = useTranslation('common.actions');
    const { t: tf } = useTranslation('common.feedback');
    const { t: tl } = useTranslation('common.labels');
    const { config } = useAppConfig();
    const { readOnlyModeEnabled } = config.featureFlags;
    const [updateCorpUserPropertiesMutation] = useUpdateCorpUserPropertiesMutation();
    const [form] = Form.useForm();

    const [saveButtonEnabled, setSaveButtonEnabled] = useState(true);
    const [data, setData] = useState<PropsData>({
        name: editModalData.name,
        title: editModalData.title,
        image: editModalData.image,
        team: editModalData.team,
        email: editModalData.email,
        slack: editModalData.slack,
        phone: editModalData.phone,
        urn: editModalData.urn,
    });

    useEffect(() => {
        setData({ ...editModalData });
    }, [editModalData]);

    // save changes function
    const onSaveChanges = () => {
        updateCorpUserPropertiesMutation({
            variables: {
                urn: editModalData?.urn || '',
                input: {
                    displayName: data.name,
                    title: data.title,
                    pictureLink: data.image,
                    teams: data.team?.split(','),
                    email: data.email,
                    slack: data.slack,
                    phone: data.phone,
                },
            },
        })
            .then(() => {
                toast.success(tf('changesSaved'), { duration: 3 });
                onSave(); // call the refetch function once save
                // clear the values from edit profile form
                setData({
                    name: '',
                    title: '',
                    image: '',
                    team: '',
                    email: '',
                    slack: '',
                    phone: '',
                    urn: '',
                });
                onClose();
            })
            .catch((e) => {
                toast.destroy();
                toast.error(t('shared.saveChangesError', { error: e.message || '' }), { duration: 3 });
                // Reset form state to original values so the rejected input is discarded
                setData({ ...editModalData });
                form.setFieldsValue({ ...editModalData });
            });
    };

    return (
        <Modal
            title={t('shared.editProfileTitle')}
            open={visible}
            onCancel={onClose}
            buttons={[
                {
                    text: tc('cancel'),
                    variant: 'text',
                    onClick: onClose,
                },
                {
                    text: tc('saveChanges'),
                    variant: 'filled',
                    id: 'editUserButton',
                    disabled: saveButtonEnabled,
                    onClick: onSaveChanges,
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
                    <Form.Item
                        name="name"
                        trigger="setValue"
                        label={
                            <Text type="span" weight="semiBold">
                                {tl('name')}
                            </Text>
                        }
                        rules={[
                            {
                                required: true,
                                message: t('user.enterDisplayNameError'),
                            },
                            { whitespace: true },
                            { min: 2, max: 50 },
                            {
                                pattern: USER_NAME_REGEX,
                                message: '',
                            },
                        ]}
                    >
                        <Input
                            // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) example-value placeholder, intentionally English
                            placeholder="John Smith"
                            value={data.name}
                            setValue={(value) => setData({ ...data, name: value })}
                            isDisabled={readOnlyModeEnabled}
                        />
                    </Form.Item>
                    <Form.Item
                        name="title"
                        trigger="setValue"
                        label={
                            <Text type="span" weight="semiBold">
                                {t('user.titleRoleLabel')}
                            </Text>
                        }
                        rules={[{ whitespace: true }, { min: 2, max: 50 }]}
                    >
                        <Input
                            // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) example-value placeholder, intentionally English
                            placeholder="Data Analyst"
                            value={data.title}
                            setValue={(value) => setData({ ...data, title: value })}
                            isDisabled={readOnlyModeEnabled}
                        />
                    </Form.Item>
                    <Tooltip
                        title={t('user.editImageUrlDisabledTooltip')}
                        overlayStyle={readOnlyModeEnabled ? {} : { display: 'none' }}
                        placement="bottom"
                    >
                        <Form.Item
                            name="image"
                            trigger="setValue"
                            label={
                                <Text type="span" weight="semiBold">
                                    {t('user.imageUrlLabel')}
                                </Text>
                            }
                            rules={[{ whitespace: true }, { type: 'url', message: t('user.invalidUrlError') }]}
                        >
                            <Input
                                // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) example-value placeholder, intentionally English
                                placeholder="https://www.example.com/photo.png"
                                value={data.image}
                                setValue={(value) => setData({ ...data, image: value })}
                                isDisabled={readOnlyModeEnabled}
                            />
                        </Form.Item>
                    </Tooltip>
                    <Form.Item
                        name="team"
                        trigger="setValue"
                        label={
                            <Text type="span" weight="semiBold">
                                {t('user.teamLabel')}
                            </Text>
                        }
                        rules={[{ whitespace: true }, { min: 2, max: 50 }]}
                    >
                        <Input
                            // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) example-value placeholder, intentionally English
                            placeholder="Product Engineering"
                            value={data.team}
                            setValue={(value) => setData({ ...data, team: value })}
                            isDisabled={readOnlyModeEnabled}
                        />
                    </Form.Item>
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
                                required: true,
                                message: t('user.enterEmailError'),
                            },
                            {
                                type: 'email',
                                message: t('shared.invalidEmailError'),
                            },
                            { whitespace: true },
                            { min: 2, max: 50 },
                        ]}
                    >
                        <Input
                            // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) example-value placeholder, intentionally English
                            placeholder="john.smith@example.com"
                            value={data.email}
                            setValue={(value) => setData({ ...data, email: value })}
                            isDisabled={readOnlyModeEnabled}
                        />
                    </Form.Item>
                    <Form.Item
                        name="slack"
                        trigger="setValue"
                        label={
                            <>
                                <Text type="span" weight="semiBold">
                                    {t('user.slackMemberIdLabel')}
                                </Text>
                            </>
                        }
                        rules={[{ whitespace: true }, { min: 2, max: 50 }]}
                    >
                        <StyledInput
                            placeholder="ABC12345678"
                            value={data.slack}
                            setValue={(value) => setData({ ...data, slack: value })}
                            isDisabled={readOnlyModeEnabled}
                        />
                    </Form.Item>
                    <StyledText color="textSecondary">
                        <Trans
                            t={t}
                            i18nKey="user.slackMemberIdHelp"
                            components={{
                                icon: <DotsThreeVertical />,
                                anchor: (
                                    // eslint-disable-next-line jsx-a11y/anchor-has-content, jsx-a11y/control-has-associated-label
                                    <a
                                        href="https://slack.com/intl/en-ca/help/articles/212906697-Where-can-I-find-my-Slack-member-ID-"
                                        target="_blank"
                                        rel="noreferrer"
                                    />
                                ),
                            }}
                        />
                    </StyledText>
                    <Form.Item
                        name="phone"
                        trigger="setValue"
                        label={
                            <Text type="span" weight="semiBold">
                                {t('shared.phoneLabel')}
                            </Text>
                        }
                        rules={[
                            {
                                pattern: PHONE_REGEX,
                                message: t('user.invalidPhoneError'),
                            },
                            {
                                min: 5,
                                max: 15,
                            },
                        ]}
                    >
                        <Input
                            // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) example-value placeholder, intentionally English
                            placeholder="444-999-9999"
                            value={data.phone}
                            setValue={(value) => setData({ ...data, phone: value })}
                            isDisabled={readOnlyModeEnabled}
                        />
                    </Form.Item>
                </Form>
            </div>
        </Modal>
    );
}
