import { Icon, Table, Text } from '@components';
import { DotsThreeVertical } from '@phosphor-icons/react/dist/csr/DotsThreeVertical';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { SchemaField, SchemaMetadata } from '@types';

const TitleText = styled(Text)`
    margin-bottom: 20px;
`;

const Container = styled.div`
    padding: 28px;
    height: 100%;
`;

const SummaryContainer = styled.div`
    width: 100%;
    display: flex;
    align-items: center;
`;

const TableWrapper = styled.div`
    width: 100%;
    height: 100%;
`;

type Props = {
    schema: SchemaMetadata;
};

export const SchemaSummary = ({ schema }: Props) => {
    const { t } = useTranslation('entity.profile.validations');
    const columns = [
        {
            key: 'name',
            title: (
                <Text type="span" color="textSecondary">
                    {t('schemaSummary.nameColumn')}
                </Text>
            ),
            render: (field: SchemaField) => <>{field.fieldPath}</>,
        },
        {
            key: 'type',
            title: (
                <Text type="span" color="textSecondary">
                    {t('schemaSummary.typeColumn')}
                </Text>
            ),
            render: (field: SchemaField) => <>{field.nativeDataType}</>,
        },
        {
            key: 'actions',
            title: <Icon icon={DotsThreeVertical} size="md" />,
            render: () => undefined,
        },
    ];

    const data = (schema?.fields || []).map((field) => ({
        ...field,
        key: field.fieldPath,
    }));

    return (
        <Container>
            <TitleText type="div" color="textTertiary">
                {t('schemaSummary.schemaTitle')}
            </TitleText>
            <SummaryContainer>
                <TableWrapper>
                    <Table columns={columns} data={data} rowKey="key" />
                </TableWrapper>
            </SummaryContainer>
        </Container>
    );
};
