import { Button } from '@components';
import React from 'react';
import { useHistory } from 'react-router';
import styled, { useTheme } from 'styled-components';

import analytics, { Event, EventType } from '@app/analytics';
import { getQuickFilterDetails } from '@app/searchV2/autoComplete/quickFilters/utils';
import { navigateToSearchUrl } from '@app/searchV2/utils/navigateToSearchUrl';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { useQuickFiltersContext } from '@providers/QuickFiltersContext';

import { QuickFilter as QuickFilterType } from '@types';

const QuickFilterWrapper = styled(Button)`
    margin: 4px;
`;

const LabelWrapper = styled.span`
    margin-left: 4px;
`;

interface Props {
    quickFilter: QuickFilterType;
    searchQuery?: string;
    setIsDropdownVisible: React.Dispatch<React.SetStateAction<boolean>>;
}

export default function QuickFilter({ quickFilter, searchQuery, setIsDropdownVisible }: Props) {
    const entityRegistry = useEntityRegistry();
    const history = useHistory();
    const { selectedQuickFilter, setSelectedQuickFilter } = useQuickFiltersContext();
    const theme = useTheme();

    const isSelected = selectedQuickFilter?.value === quickFilter.value;
    const { label, icon } = getQuickFilterDetails(quickFilter, entityRegistry, theme.colors.icon);

    function emitTrackingEvent(isSelecting: boolean) {
        analytics.event({
            type: isSelecting ? EventType.SelectQuickFilterEvent : EventType.DeselectQuickFilterEvent,
            quickFilterType: quickFilter.field,
            quickFilterValue: quickFilter.value,
        } as Event);
    }

    function handleClick() {
        if (isSelected) {
            setSelectedQuickFilter(null);
            emitTrackingEvent(false);
        } else {
            setSelectedQuickFilter(quickFilter);
            emitTrackingEvent(true);

            navigateToSearchUrl({
                query: searchQuery || '*',
                filters: [
                    {
                        field: quickFilter.field,
                        values: [quickFilter.value],
                    },
                ],
                history,
            });
            setIsDropdownVisible(false);
        }
    }

    return (
        <QuickFilterWrapper
            variant={isSelected ? 'secondary' : 'outline'}
            color={isSelected ? 'primary' : 'gray'}
            size="sm"
            onClick={handleClick}
            data-testid={`quick-filter-${quickFilter.value}`}
        >
            {icon}
            <LabelWrapper>{label}</LabelWrapper>
        </QuickFilterWrapper>
    );
}
