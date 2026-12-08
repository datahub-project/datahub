import { DatePicker, SimpleSelect } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useSetLineageTimeRange } from '@app/entityV2/shared/tabs/Lineage/LineageTabTimeSelector';
import { Datetime, getTimeRangeDescription } from '@app/lineageV3/LineageTimeSelector';
import useLineageFilterOptions from '@app/lineageV3/controls/useLineageFilterOptions';
import {
    useGetDefaultLineageStartTimeMillis,
    useGetLineageTimeParams,
} from '@app/lineageV3/utils/useGetLineageTimeParams';
import dayjs from '@utils/dayjs';

const ALL_TIME = 'all';
const CUSTOM_RANGE = 'custom';
const TIME_RANGE_PRESET_DAYS = [7, 14, 28];

const DateRow = styled.div`
    display: flex;
    gap: 8px;
    padding: 8px;
`;

// Fixed, so hovering a day (which previews it in the input) or picking one doesn't resize the menu.
// 200px fits the widest date with its clear button, and the longest placeholder translation, with some to spare.
const DateField = styled.div`
    width: 200px;
`;

/** Advanced options (graph filter switches) as a multi-select labeled with a count of the active ones; the clear X turns them all off. */
export function LineageFiltersSelect() {
    const { t } = useTranslation('lineage');
    const { options, values, disabledValues, onUpdate } = useLineageFilterOptions();

    return (
        <SimpleSelect
            options={options}
            values={values}
            disabledValues={disabledValues}
            onUpdate={onUpdate}
            onClear={() => onUpdate([])}
            isMultiSelect
            showClear
            width="fit-content"
            placeholder={t('controls.advanced.title')}
            selectLabelProps={{ variant: 'labeled', label: t('controls.advanced.title') }}
            optionDataTestId={(option) => `lineage-filter-${option.value}`}
            dataTestId="lineage-filters-select"
            placement="bottomRight"
        />
    );
}

/** The time range in effect: presets, or custom dates from the footer. The clear X returns to the default. */
export function LineageTimeRangeSelect() {
    const { t } = useTranslation('lineage');
    const { startTimeMillis, endTimeMillis, isDefault } = useGetLineageTimeParams();
    const defaultStartTimeMillis = useGetDefaultLineageStartTimeMillis();
    const setTimeRange = useSetLineageTimeRange();

    const start = startTimeMillis ? dayjs(startTimeMillis) : null;
    const end = endTimeMillis ? dayjs(endTimeMillis) : null;
    const currentLabel =
        start && end
            ? t('controls.timeRange.between', { start: start.format('ll'), end: end.format('ll') })
            : getTimeRangeDescription(start, end);

    const presets = [
        ...TIME_RANGE_PRESET_DAYS.map((days) => ({
            value: String(days),
            label: getTimeRangeDescription(dayjs().subtract(days, 'days'), null),
        })),
        { value: ALL_TIME, label: getTimeRangeDescription(null, null) },
    ];
    const matchingPreset = end ? undefined : presets.find((preset) => preset.label === currentLabel);
    const options = matchingPreset ? presets : [...presets, { value: CUSTOM_RANGE, label: currentLabel }];

    const onSelect = (value: string | undefined) => {
        if (!value || value === CUSTOM_RANGE) return;
        setTimeRange(value === ALL_TIME ? null : dayjs().subtract(Number(value), 'days').startOf('day'), null);
    };

    // The date pickers report their value on mount too, so only a real change moves the range.
    const onStartChange = (value: Datetime | undefined) => {
        const next = value?.startOf('day') ?? null;
        if ((next?.valueOf() ?? null) !== (start?.valueOf() ?? null)) setTimeRange(next, end);
    };
    const onEndChange = (value: Datetime | undefined) => {
        const next = value?.endOf('day') ?? null;
        if ((next?.valueOf() ?? null) !== (end?.valueOf() ?? null)) setTimeRange(start, next);
    };

    return (
        <SimpleSelect
            options={options}
            values={[matchingPreset?.value ?? CUSTOM_RANGE]}
            onUpdate={(values) => onSelect(values[0])}
            onClear={() => setTimeRange(defaultStartTimeMillis ? dayjs(defaultStartTimeMillis) : null, null)}
            showClear={!isDefault}
            width="fit-content"
            sortSelectedFirst={false}
            dataTestId="lineage-time-range-select"
            placement="bottomRight"
            renderOptionsFooter={() => (
                <DateRow>
                    <DateField>
                        <DatePicker
                            label={t('controls.timeRange.start')}
                            placeholder={t('controls.timeRange.datePlaceholder')}
                            showClear
                            value={start}
                            onChange={onStartChange}
                            disabledDate={(day) => !!day && day > (end ?? dayjs().endOf('day'))}
                        />
                    </DateField>
                    <DateField>
                        <DatePicker
                            label={t('controls.timeRange.end')}
                            placeholder={t('controls.timeRange.datePlaceholder')}
                            showClear
                            value={end}
                            onChange={onEndChange}
                            disabledDate={(day) => !!day && (day > dayjs().endOf('day') || (!!start && day < start))}
                        />
                    </DateField>
                </DateRow>
            )}
        />
    );
}
