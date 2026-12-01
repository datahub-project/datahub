import { OverflowText } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { ExecutionRequestRecord } from '@app/ingestV2/executions/types';
import { NameColumn } from '@app/ingestV2/source/IngestionSourceTableColumns';

const TextContainer = styled(OverflowText)`
    white-space: nowrap;
    color: ${(props) => props.theme.colors.textSecondary};
`;

interface Props {
    record: ExecutionRequestRecord;
    navigateToSource: () => void;
}

export default function SourceColumn({ record, navigateToSource }: Props) {
    const { t } = useTranslation('ingestion');

    if (record.type && record.name) {
        return <NameColumn type={record.type} record={record} onNameClick={navigateToSource} />;
    }

    return (
        <TextContainer tooltip={record.name} showArrow={false}>
            {t('executions.deletedSource')}
        </TextContainer>
    );
}
