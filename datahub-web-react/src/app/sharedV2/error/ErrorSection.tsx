import React from 'react';
import { Trans, useTranslation } from 'react-i18next';
import styled, { useTheme } from 'styled-components';

import { Heading } from '@components/components/Heading';
import { Link } from '@components/components/Link';
import { Text } from '@components/components/Text';

import { DATAHUB_GITHUB_URL } from '@app/sharedV2/constants';

import dataHubLogo from '@images/datahublogo.png';

const Section = styled.div`
    width: auto;
    margin-top: 40px;
    margin-left: 60px;
`;

const Logo = styled.img`
    width: 40px;
`;

const TitleText = styled(Text)`
    margin-left: 8px;
`;

const TitleSection = styled.div`
    display: flex;
    align-items: center;
    margin-bottom: 20px;
`;

const MessageSection = styled.div`
    margin-bottom: 20px;
`;

const MessageTitle = styled.div`
    margin-bottom: 12px;
`;

const ResourceList = styled.ul`
    font-size: 14px;
`;

const ResourceListItem = styled.li`
    margin-bottom: 4px;
`;

const resources = [
    {
        /* untranslated-text */
        label: 'DataHub Project',
        path: 'https://docs.datahub.com',
        shouldOpenInNewTab: true,
        description: 'DataHub Project website',
    },
    {
        /* untranslated-text */
        label: 'DataHub Docs',
        path: 'https://docs.datahub.com/docs',
        shouldOpenInNewTab: true,
    },
    {
        /* untranslated-text */
        label: 'DataHub GitHub',
        path: DATAHUB_GITHUB_URL,
        shouldOpenInNewTab: true,
    },
];

export const ErrorSection = (): JSX.Element => {
    const { t } = useTranslation('shared.error');
    const themeConfig = useTheme();
    const themeLogo = themeConfig.assets.logoUrl || dataHubLogo;

    return (
        <Section>
            <div>
                <TitleSection>
                    <Logo src={themeLogo} alt="" />
                    <TitleText type="span" size="xl" weight="semiBold" color="textSecondary">
                        {themeConfig.content.title}
                    </TitleText>
                </TitleSection>
                <MessageSection>
                    <MessageTitle>
                        <Heading type="h2" size="4xl" weight="semiBold">
                            {t('section.title')}
                        </Heading>
                    </MessageTitle>
                    <Text color="textSecondary">{t('section.description')}</Text>
                </MessageSection>
                <div>
                    <Text color="textSecondary">
                        <Trans t={t} i18nKey="section.needSupport" components={{ bold: <b /> }} />
                    </Text>
                    <ResourceList>
                        {resources.map((resource) => (
                            <ResourceListItem key={resource.path}>
                                <Link href={resource.path}>{resource.label}</Link>
                            </ResourceListItem>
                        ))}
                    </ResourceList>
                </div>
            </div>
        </Section>
    );
};
