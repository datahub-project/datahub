import { Axis, BarSeries, BarStack, Grid, XYChart } from '@visx/xychart';
import React from 'react';
import { useTheme } from 'styled-components';

import { ParentWidth } from '@components/components/ParentWidth/ParentWidth';

import { Legend } from '@app/dataviz/Legend';
import { ChartWrapper } from '@app/dataviz/components';
import { abbreviateNumber } from '@app/dataviz/utils';
import dayjs from '@utils/dayjs';

export const BarChart = <Data extends object, DataKeys>({
    data,
    dataKeys,
    xAccessor,
    yAccessor,
    colorAccessor,
    tickFormat = 'MMM D',
    yAxisLabel,
}: {
    data: any;
    dataKeys: DataKeys;
    xAccessor: (d: Data) => string;
    yAccessor: (d: any, key: string) => string;
    colorAccessor: (d: string) => string;
    tickFormat?: string;
    yAxisLabel?: string;
}) => {
    const theme = useTheme();
    if (!Array.isArray(dataKeys)) throw new Error('Datakeys must be an array');

    const multipleData = dataKeys.length > 1;
    const margin = { top: 20, right: 20, bottom: 30, left: 60 };
    const tickCount = Math.max(1, Math.min(data.length, 10));

    return (
        <ChartWrapper>
            <ParentWidth>
                {({ width }) => {
                    if (!width) return null;

                    return (
                        <>
                            <XYChart
                                width={width}
                                height={255}
                                xScale={{ type: 'band', nice: true, invert: true, paddingInner: 0.3 }}
                                yScale={{ type: 'linear' }}
                                margin={margin}
                                captureEvents={false}
                            >
                                <Grid
                                    columns={false}
                                    numTicks={tickCount}
                                    lineStyle={{ stroke: theme.colors.border }}
                                />
                                {multipleData ? (
                                    <BarStack>
                                        {dataKeys
                                            .slice()
                                            .reverse()
                                            .map((dK) => (
                                                <BarSeries
                                                    key={dK}
                                                    dataKey={dK}
                                                    data={data}
                                                    xAccessor={xAccessor}
                                                    yAccessor={(d) => yAccessor(d, dK)}
                                                    colorAccessor={() => colorAccessor(dK)}
                                                />
                                            ))}
                                    </BarStack>
                                ) : (
                                    <BarSeries
                                        dataKey={dataKeys[0]}
                                        data={data}
                                        xAccessor={xAccessor}
                                        yAccessor={(d) => yAccessor(d, dataKeys[0])}
                                        colorAccessor={() => colorAccessor(dataKeys[0])}
                                        radiusTop
                                    />
                                )}
                                <Axis
                                    orientation="bottom"
                                    numTicks={Math.round(width / 100)}
                                    tickFormat={(d) => dayjs(d).format(tickFormat)}
                                    hideAxisLine
                                />
                                {/* Left Axis is for COUNT/NUMBER values only */}
                                <Axis
                                    orientation="left"
                                    label={yAxisLabel}
                                    labelOffset={20}
                                    numTicks={tickCount}
                                    tickLineProps={{ strokeWidth: 1 }}
                                    tickFormat={(value) => (Number.isInteger(value) ? value : '')}
                                    tickComponent={({ x, y, formattedValue }) => (
                                        <text x={x} y={y} dy={3} dx={-3} fontSize="10" textAnchor="end">
                                            <tspan>{abbreviateNumber(formattedValue)}</tspan>
                                        </text>
                                    )}
                                    hideAxisLine
                                />
                            </XYChart>
                            <Legend scale={colorAccessor} />
                        </>
                    );
                }}
            </ParentWidth>
        </ChartWrapper>
    );
};
