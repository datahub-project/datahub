import { Text, Tooltip } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components/macro';

import { generateColor } from '@app/entityV2/shared/components/styled/StyledTag';
import { formatNumber, formatNumberWithoutAbbreviation } from '@app/sharedV2/formatNumber';

const Card = styled(Link)`
    align-items: center;
    background-color: ${(props) => props.theme.colors.bg};
    border: 1.5px solid ${(props) => props.theme.colors.border};
    border-radius: 10px;
    display: flex;
    justify-content: start;
    min-width: 180px;
    padding: 16px;
    :hover {
        border: 1.5px solid ${(props) => props.theme.colors.borderInformation};
        cursor: pointer;
    }
`;

const TextColumn = styled.div`
    overflow: hidden;
`;

const Name = styled(Text).attrs({ type: 'div', size: 'lg', color: 'textTertiary' })`
    overflow: hidden;
    text-overflow: ellipsis;
    text-transform: capitalize;
    max-width: 160px;
    white-space: nowrap;
`;

const IconWrapper = styled.div<{ color?: string; backgroundColor?: string }>`
    align-items: center;
    border-radius: 12px;
    background-color: ${(props) => props.backgroundColor || props.theme.colors.bgSurface};
    display: flex;
    height: 50px;
    justify-content: center;
    margin-right: 14px;
    min-width: 50px;
    padding: 6px;
    font-size: 30px;
`;

const Count = styled(Text).attrs({ type: 'div', size: '2xl', color: 'text' })`
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
`;

type Props = {
    icon: JSX.Element;
    type: string;
    name: string;
    tooltipDescriptor?: string;
    count: number;
    link: string;
};

export function EntityCountCard({ icon, name, type, tooltipDescriptor, count, link }: Props) {
    const { t } = useTranslation('shared.misc');
    const card = (
        <Card to={link}>
            <IconWrapper backgroundColor={`${generateColor.hex(type)}30`}>{icon}</IconWrapper>
            <TextColumn>
                <Name>{name}</Name>
                {(count !== undefined && <Count>{formatNumber(count)}</Count>) || null}
            </TextColumn>
        </Card>
    );

    if (tooltipDescriptor) {
        return (
            <Tooltip
                title={t('entityCountCard.viewCountTooltip', {
                    formattedCount: formatNumberWithoutAbbreviation(count),
                    tooltipDescriptor,
                })}
                showArrow={false}
                placement="bottom"
            >
                {card}
            </Tooltip>
        );
    }
    return card;
}
