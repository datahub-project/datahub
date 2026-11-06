import { Button } from '@components';
import { CaretDoubleDown } from '@phosphor-icons/react/dist/csr/CaretDoubleDown';
import React, { useCallback, useContext, useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { LINEAGE_FILTER_PAGINATION, LineageFilter, LineageNodesContext } from '@app/lineageV3/common';

const MAX_INCREASE = 100;
const LINE_HEIGHT = '1.5em';
const BUTTON_ICON = { icon: CaretDoubleDown };

const ExtraButtons = styled.div`
    display: none;
    position: absolute;
    top: calc(${LINE_HEIGHT} + 1px);

    flex-direction: column;
    align-items: end;
    gap: 4px;
    padding: 4px;
    background-color: ${(props) => props.theme.colors.bg};
    z-index: 2;
`;

const Wrapper = styled.div`
    position: relative;
    flex-shrink: 0;

    display: flex;
    align-items: center;
    justify-content: right;
    min-width: 71px;

    :hover {
        ${ExtraButtons} {
            display: flex;
        }
    }
`;

interface Props {
    data: LineageFilter;
    numMatches: number;
}

export function ShowMoreButton({ data, numMatches }: Props) {
    const { t } = useTranslation('lineage');
    const { direction, contents, limit, parent } = data;
    const { nodes, setDisplayVersion } = useContext(LineageNodesContext);

    const maximum = numMatches || contents.length;

    const setPagination = useCallback(
        (value: number) => {
            const filters = nodes.get(parent)?.filters[direction];
            if (filters?.limit) {
                // To zoom in on newly added nodes on click, uncomment below and pass into setDisplayVersion
                // Should match useProcessData.applyFilters logic
                // const newNodes = [
                //     id,
                //     ...contents.slice(maximum - filters.limit - increment, maximum - filters.limit),
                // ];
                filters.limit = value;
                setDisplayVersion(([v, n]) => [v + 1, n]);
            }
        },
        [direction, parent, nodes, setDisplayVersion],
    );

    const buttons = useMemo(() => {
        const list: JSX.Element[] = [];
        if (limit < maximum) {
            list.push(
                <Button
                    variant="link"
                    size="xs"
                    icon={BUTTON_ICON}
                    iconPosition="right"
                    key="show-more"
                    onClick={() => setPagination(Math.min(limit + LINEAGE_FILTER_PAGINATION, maximum))}
                    data-testid="show-more"
                >
                    {limit + LINEAGE_FILTER_PAGINATION >= maximum ? t('filter.showAll') : t('filter.showMore')}
                </Button>,
            );
        }
        if (limit > LINEAGE_FILTER_PAGINATION) {
            list.push(
                <Button
                    variant="link"
                    size="xs"
                    icon={BUTTON_ICON}
                    iconPosition="right"
                    key="show-less"
                    onClick={() => setPagination(Math.min(maximum, limit) - LINEAGE_FILTER_PAGINATION)}
                    data-testid="show-less"
                >
                    {t('filter.showLess')}
                </Button>,
            );
        }
        if (limit + LINEAGE_FILTER_PAGINATION < maximum && limit + MAX_INCREASE >= maximum) {
            list.push(
                <Button
                    variant="link"
                    size="xs"
                    icon={BUTTON_ICON}
                    iconPosition="right"
                    key="show-all"
                    onClick={() => setPagination(maximum)}
                    data-testid="show-all"
                >
                    {t('filter.showAll')}
                </Button>,
            );
        }
        if (limit + MAX_INCREASE < maximum) {
            list.push(
                <Button
                    variant="link"
                    size="xs"
                    icon={BUTTON_ICON}
                    iconPosition="right"
                    key="show-max"
                    onClick={() => setPagination(limit + MAX_INCREASE)}
                    data-testid="show-max"
                >
                    {t('filter.showPlusCount', { count: MAX_INCREASE })}
                </Button>,
            );
        }
        return list;
    }, [limit, maximum, setPagination, t]);

    if (!buttons.length) return null;
    return (
        <Wrapper className="show-more" data-testid="show-max-wrapper">
            {buttons[0]}
            {buttons.length > 1 && <ExtraButtons>{buttons.slice(1)}</ExtraButtons>}
        </Wrapper>
    );
}
