import { Button, Card, Divider, Pill, StructuredPopover, Switch, Text } from '@components';
import { ArrowRight } from '@phosphor-icons/react/dist/csr/ArrowRight';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

const CardSpacer = styled.div`
    margin-bottom: 24px;
`;

const FeatureOptionRow = styled.div`
    display: flex;
    justify-content: space-between;

    &:not(:last-child) {
        margin-bottom: 8px;
    }
`;

const SettingsOptionRow = styled.div`
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 0 16px;

    &:not(:last-child) {
        margin-bottom: 8px;
    }
`;

const OptionTitle = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
`;

export interface FeatureType {
    key: string;
    title: string;
    description: string;
    settings: Array<{
        key: string;
        title: string;
        isAvailable: boolean;
        buttonText: string;
        onClick?: () => void;
    }>;
    options: Array<{
        key: string;
        title: string;
        description: string;
        isAvailable: boolean;
        isDisabled: boolean;
        disabledMessage?: string;
        checked: boolean;
        onChange?: (checked: boolean) => void;
    }>;
    isNew: boolean;
    learnMoreLink?: string;
}

export const Feature = ({ key, title, description, settings, options, isNew, learnMoreLink }: FeatureType) => {
    const { t } = useTranslation('settings.features');

    return (
        <CardSpacer key={key}>
            <Card
                title={title}
                subTitle={description}
                pill={isNew ? <Pill color="blue" size="sm" label={t('newLabel')} /> : undefined}
                button={
                    learnMoreLink ? (
                        <Button
                            variant="text"
                            onClick={() => window.open(learnMoreLink, '_blank')}
                            icon={{ icon: ArrowRight }}
                            iconPosition="right"
                        >
                            {t('learnMore')}
                        </Button>
                    ) : undefined
                }
                isCardClickable={false}
            >
                <Card isCardClickable={false} padding="16px">
                    {options.map((option, index) => (
                        <>
                            <FeatureOptionRow key={option.key}>
                                <span>
                                    <OptionTitle>
                                        <Text weight="semiBold" color="textSecondary">
                                            {option.title}
                                        </Text>
                                        {!option.isAvailable && (
                                            <Pill color="primary" size="sm" label={t('onlyOnCloud')} />
                                        )}
                                    </OptionTitle>
                                    <Text size="sm" color="textSecondary">
                                        {option.description}
                                    </Text>
                                </span>
                                {option.disabledMessage ? (
                                    <StructuredPopover
                                        title={option.disabledMessage}
                                        placement="top"
                                        showArrow
                                        mouseEnterDelay={0.1}
                                        mouseLeaveDelay={0.1}
                                    >
                                        <span style={{ cursor: 'default' }}>
                                            <Switch
                                                label=""
                                                checked={option.checked}
                                                onChange={(e) =>
                                                    option.onChange ? option.onChange(e.target.checked) : null
                                                }
                                                disabled={!option.isAvailable || option.isDisabled}
                                            />
                                        </span>
                                    </StructuredPopover>
                                ) : (
                                    <Switch
                                        label=""
                                        checked={option.checked}
                                        onChange={(e) => (option.onChange ? option.onChange(e.target.checked) : null)}
                                        disabled={!option.isAvailable || option.isDisabled}
                                    />
                                )}
                            </FeatureOptionRow>
                            {index !== options.length - 1 && <Divider />}
                        </>
                    ))}
                </Card>
                {settings.map((option) => (
                    <>
                        <SettingsOptionRow key={option.key}>
                            <span>
                                <OptionTitle>
                                    <Text weight="semiBold" color="textSecondary">
                                        {option.title}
                                    </Text>
                                    <Pill color="primary" size="sm" label={t('cloudLabel')} />
                                </OptionTitle>
                            </span>
                            <StructuredPopover
                                title={option.isAvailable ? '' : t('onlyOnCloud')}
                                placement="left"
                                showArrow
                                mouseEnterDelay={0.1}
                                mouseLeaveDelay={0.1}
                            >
                                <span>
                                    <Button onClick={option.onClick} disabled={!option.isAvailable}>
                                        {option.buttonText}
                                    </Button>
                                </span>
                            </StructuredPopover>
                        </SettingsOptionRow>
                    </>
                ))}
            </Card>
        </CardSpacer>
    );
};
