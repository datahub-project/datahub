import React, { useCallback } from 'react';
import { useHistory, useLocation } from 'react-router';

import analytics, { EventType } from '@app/analytics';
import LineageTimeSelector, { Datetime } from '@app/lineageV3/LineageTimeSelector';
import { useGetLineageTimeParams } from '@app/lineageV3/utils/useGetLineageTimeParams';
import { getTimeFromNow } from '@app/sharedV2/time/timeUtils';
import updateQueryParams from '@app/sharedV2/updateQueryParams';

/** Writes a lineage time range to the url, where the graph reads it, and logs the change. */
export function useSetLineageTimeRange() {
    const history = useHistory();
    const location = useLocation();

    return useCallback(
        (start: Datetime, end: Datetime) => {
            const startTimeMillisValue = start?.valueOf();
            const endTimeMillisValue = end?.valueOf();
            const relativeStartDate = getTimeFromNow(startTimeMillisValue);
            const relativeEndDate = getTimeFromNow(endTimeMillisValue);
            analytics.event({
                type: EventType.LineageGraphTimeRangeSelectionEvent,
                relativeStartDate,
                relativeEndDate,
            });

            const isAllTimeLineage = !start && !end;

            updateQueryParams(
                {
                    start_time_millis: startTimeMillisValue?.toString(),
                    end_time_millis: endTimeMillisValue?.toString(),
                    show_all_time_lineage: isAllTimeLineage ? 'true' : undefined,
                },
                location,
                history,
            );
        },
        [history, location],
    );
}

export default function LineageTabTimeSelector() {
    const { startTimeMillis, endTimeMillis } = useGetLineageTimeParams();
    const lineageTimeSelectorOnChange = useSetLineageTimeRange();

    return (
        <LineageTimeSelector
            onChange={lineageTimeSelectorOnChange}
            startTimeMillis={startTimeMillis}
            endTimeMillis={endTimeMillis}
        />
    );
}
