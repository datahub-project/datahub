import { Text, Tooltip } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { StructuredReportLogEntry } from '@app/ingestV2/executions/components/reporting/types';

const Container = styled.div`
    display: flex;
    flex-direction: column;
    gap: 8px;
    margin-left: 12px;
`;

const Title = styled(Text).attrs({ type: 'div', size: 'md', weight: 'bold' })``;

const Item = styled(Text).attrs({ type: 'pre', size: 'sm', color: 'textSecondary' })`
    padding: 6px;
    border-radius: 2px;
    background-color: ${(props) => props.theme.colors.bgSurface};
`;

interface Props {
    item: StructuredReportLogEntry;
}

export function StructuredReportItemContext({ item }: Props) {
    const { t } = useTranslation('ingestion');
    return (
        <Container>
            <Tooltip showArrow={false} title={t('report.contextTooltip')} placement="left">
                <Title>{t('report.contextTitle')}</Title>
            </Tooltip>
            {(item.context?.length || 0) > 0
                ? // eslint-disable-next-line react/no-array-index-key
                  item.context.map((contextItem, index) => <Item key={`${contextItem}-${index}`}>{contextItem}</Item>)
                : t('report.noContext')}
        </Container>
    );
}
