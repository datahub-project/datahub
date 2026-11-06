import { Table } from '@components';
import { DotsThreeVertical } from '@phosphor-icons/react/dist/csr/DotsThreeVertical';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { SchemaField, SchemaMetadata } from '@types';

const TitleText = styled.div`
    color: ${(props) => props.theme.colors.textTertiary};
    margin-bottom: 20px;
    letter-spacing; 4px;

`;

const ColumnHeader = styled.div`
    color: ${(props) => props.theme.colors.textSecondary};
    letter-spacing; 4px;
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
    border-radius: 8px;
    box-shadow: ${(props) => props.theme.colors.shadowXs};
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
            title: <ColumnHeader>{t('schemaSummary.nameColumn')}</ColumnHeader>,
            render: (field: SchemaField) => <>{field.fieldPath}</>,
        },
        {
            key: 'type',
            title: <ColumnHeader>{t('schemaSummary.typeColumn')}</ColumnHeader>,
            render: (field: SchemaField) => <>{field.nativeDataType}</>,
        },
        {
            key: 'actions',
            title: <DotsThreeVertical />,
            render: () => undefined,
        },
    ];

    const data = (schema?.fields || []).map((field) => ({
        ...field,
        key: field.fieldPath,
    }));

    return (
        <Container>
            <TitleText>{t('schemaSummary.schemaTitle')}</TitleText>
            <SummaryContainer>
                <TableWrapper>
                    <Table columns={columns} data={data} rowKey="key" />
                </TableWrapper>
            </SummaryContainer>
        </Container>
    );
};
