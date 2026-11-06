import { Divider, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { useParams } from 'react-router';
import styled from 'styled-components';

import { decodeUrn } from '@app/entityV2/shared/utils';
import { Message } from '@app/sharedV2/Message';

import { useGetExternalRoleQuery } from '@graphql/accessrole.generated';

const PageContainer = styled.div`
    padding: 32px 100px;
`;

const LoadingMessage = styled(Message)`
    margin-top: 10%;
`;

type RolePageParams = {
    urn: string;
};

const TitleText = styled(Text)`
    display: inline-block;
    margin: 0px 7px;
`;

const Paragraph = styled(Text)`
    margin-bottom: 1em;
    padding: 5px 0px;
`;

export default function RoleEntityProfile() {
    const { t } = useTranslation('entity.types');
    const { t: tf } = useTranslation('common.feedback');
    const { urn: encodedUrn } = useParams<RolePageParams>();
    const urn = decodeUrn(encodedUrn);
    const { data, loading } = useGetExternalRoleQuery({ variables: { urn } });

    return (
        <PageContainer>
            {loading && <LoadingMessage type="loading" content={tf('loading')} />}
            <Text type="div" size="sm" weight="bold" color="textTertiary">
                {t('role.name')}
            </Text>
            <TitleText type="span" size="2xl" weight="bold" color="text">
                {data?.role?.properties?.name}
            </TitleText>
            <Divider />
            {/* Role Description */}
            <Text type="div" size="md" weight="bold" color="text">
                {t('tab.about')}
            </Text>
            <Paragraph size="sm">{data?.role?.properties?.description}</Paragraph>
        </PageContainer>
    );
}
