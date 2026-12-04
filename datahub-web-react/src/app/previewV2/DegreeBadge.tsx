import { Tooltip } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { getNumberWithOrdinal } from '@app/entityV2/shared/utils';

const DegreeText = styled.div`
    border-radius: 18px;
    background: ${(props) => props.theme.colors.bgSurface};
    padding: 3px 5px;
    font-size: 12px;
    font-weight: 700;
    width: fit-content;
    color: ${(props) => props.theme.colors.textTertiary};
`;

type Props = {
    /** How many lineage hops the result is from the entity whose lineage is shown. */
    degree: number;
    /** The entity whose lineage is shown. */
    connectionName?: string | null;
};

/** Marks an impact analysis result with its lineage degree: 1st, 2nd or 3rd+. */
export default function DegreeBadge({ degree, connectionName }: Props) {
    const { t } = useTranslation('entity.preview');
    return (
        <Tooltip
            title={t('degreeConnectionTooltip', {
                ordinalText: getNumberWithOrdinal(degree),
                connectionName: connectionName || t('sourceEntityFallback'),
            })}
        >
            <DegreeText data-testid="lineage-degree-badge">{getNumberWithOrdinal(degree)}</DegreeText>
        </Tooltip>
    );
}
