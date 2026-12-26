import { Button } from '@components';
import React, { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { FilterField } from '@app/searchV2/filters/types';
import { useFilterDisplayName } from '@app/searchV2/filters/utils';
import { parseNumberInput } from '@app/searchV2/filters/value/numberUtils';
import useGetSearchQueryInputs from '@app/searchV2/useGetSearchQueryInputs';
import { Input, Text } from '@src/alchemy-components';
import { FacetFilterInput, FacetMetadata, FilterOperator } from '@src/types.generated';

const Container = styled.div`
    padding: 16px;
    background-color: ${(props) => props.theme.colors.bg};
    box-shadow: ${(props) => props.theme.colors.shadowLg};
    border-radius: 8px;
    min-width: 225px;
    display: flex;
    flex-direction: column;
    gap: 8px;
`;

const Row = styled.div`
    display: flex;
    gap: 8px;
`;

const LOWER_BOUND_CONDITIONS = [FilterOperator.GreaterThan, FilterOperator.GreaterThanOrEqualTo];
const UPPER_BOUND_CONDITIONS = [FilterOperator.LessThan, FilterOperator.LessThanOrEqualTo];

interface Props {
    field: FilterField | FacetMetadata;
    manuallyUpdateFilters: (newValues: FacetFilterInput[]) => void;
    // The filters of the search this menu applies to. Defaults to the page URL's filters, which is
    // wrong for searches whose filters live elsewhere (an embedded list search, for example).
    activeFilters?: FacetFilterInput[];
}

/**
 * Range picker for numeric structured properties: a lower and an upper bound, inclusive unless the
 * user made one strict from the active filter pill. Applying replaces any other filter on the same
 * property (for example an exact "is 30"), which the menu names first; a range is removed with the pill's X.
 */
export default function NumberRangeMenu({ field, manuallyUpdateFilters, activeFilters: providedFilters }: Props) {
    const { t } = useTranslation('search');
    const { t: tc } = useTranslation('common.actions');
    const displayName = useFilterDisplayName(field);
    const { filters: urlFilters } = useGetSearchQueryInputs();
    const activeFilters = providedFilters ?? urlFilters;

    const { lower, upper, replacedValues } = useMemo(() => {
        const onField = activeFilters.filter((f) => f.field === field.field);
        const isBound = (f: FacetFilterInput, conditions: FilterOperator[]) =>
            !f.negated && !!f.condition && conditions.includes(f.condition);
        const others = onField.filter(
            (f) => !isBound(f, LOWER_BOUND_CONDITIONS) && !isBound(f, UPPER_BOUND_CONDITIONS),
        );
        return {
            lower: onField.find((f) => isBound(f, LOWER_BOUND_CONDITIONS)),
            upper: onField.find((f) => isBound(f, UPPER_BOUND_CONDITIONS)),
            replacedValues: others.flatMap((f) =>
                (f.values ?? []).map((v) => (f.negated ? t('filters.notValue', { value: v }) : v)),
            ),
        };
    }, [activeFilters, field.field, t]);
    const initialMin = lower?.values?.[0] ?? '';
    const initialMax = upper?.values?.[0] ?? '';

    const [min, setMin] = useState<string>(initialMin);
    const [max, setMax] = useState<string>(initialMax);

    // The popover stays mounted between opens, so follow the active filters (a removed pill, an edited
    // value or a changed URL) instead of showing stale bounds that Apply would silently re-add.
    useEffect(() => setMin(initialMin), [initialMin]);
    useEffect(() => setMax(initialMax), [initialMax]);

    const minValue = parseNumberInput(min);
    const maxValue = parseNumberInput(max);
    const isMinInvalid = min.trim() !== '' && minValue === undefined;
    const isMaxInvalid = max.trim() !== '' && maxValue === undefined;
    const isRangeInvalid = minValue !== undefined && maxValue !== undefined && minValue > maxValue;
    const canApply =
        (minValue !== undefined || maxValue !== undefined) && !isMinInvalid && !isMaxInvalid && !isRangeInvalid;

    const apply = () => {
        if (!canApply) return;
        const newFilters: FacetFilterInput[] = [];
        if (minValue !== undefined) {
            newFilters.push({
                field: field.field,
                values: [String(minValue)],
                // Keep a strict bound strict if the user set one from the filter pill.
                condition: lower?.condition ?? FilterOperator.GreaterThanOrEqualTo,
            });
        }
        if (maxValue !== undefined) {
            newFilters.push({
                field: field.field,
                values: [String(maxValue)],
                condition: upper?.condition ?? FilterOperator.LessThanOrEqualTo,
            });
        }
        manuallyUpdateFilters(newFilters);
    };

    const onKeyDown = (e: React.KeyboardEvent) => {
        if (e.key !== 'Enter') return;
        // Keep the Enter away from an enclosing antd menu, which would treat it as an item click.
        e.stopPropagation();
        apply();
    };

    return (
        <Container onKeyDown={onKeyDown}>
            <Text weight="bold">{t('filters.filterBy', { name: displayName })}</Text>
            <Row>
                <Input
                    label={t('filters.atLeast')}
                    type="number"
                    placeholder={t('filters.anyValue')}
                    inputTestId="number-range-min"
                    value={min}
                    setValue={setMin}
                    isInvalid={isMinInvalid || isRangeInvalid}
                />
                <Input
                    label={t('filters.atMost')}
                    type="number"
                    placeholder={t('filters.anyValue')}
                    inputTestId="number-range-max"
                    value={max}
                    setValue={setMax}
                    isInvalid={isMaxInvalid || isRangeInvalid}
                />
            </Row>
            {replacedValues.length > 0 && (
                <Text size="sm" data-testid="number-range-replaces">
                    {t('filters.rangeReplaces', { values: replacedValues.join(', ') })}
                </Text>
            )}
            <Button size="sm" onClick={apply} disabled={!canApply} data-testid="number-range-apply">
                {tc('apply')}
            </Button>
        </Container>
    );
}
