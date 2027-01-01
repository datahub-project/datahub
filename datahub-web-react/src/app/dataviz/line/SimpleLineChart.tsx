import { curveCatmullRom } from '@visx/curve';
import { MarkerCircle } from '@visx/marker';
import { scaleLinear, scaleTime } from '@visx/scale';
import { LinePath } from '@visx/shape';
import { extent, max } from '@visx/vendor/d3-array';
import React from 'react';

import { ParentWidth } from '@components/components/ParentWidth/ParentWidth';

import { ChartWrapper } from '@app/dataviz/components';

/* eslint-disable rulesdir/no-hardcoded-colors -- decorative SVG sparkline brand gradient; these specific
   chart colors have no semantic theme-token equivalent */
const GRADIENT_START_COLOR = '#20D3BD';
const GRADIENT_END_COLOR = '#9F33CC';
const MARKER_STROKE_COLOR = '#fff';
/* eslint-enable rulesdir/no-hardcoded-colors */

interface Props {
    data: any;
}

type Data = {
    date: string;
    value: number;
};

export const SimpleLineChart = ({ data }: Props) => {
    const getDate = (d: Data) => new Date(d.date);
    const getValue = (d: Data) => d.value;

    const markerEnd = 'url(#marker-circle)';

    return (
        <ChartWrapper>
            <ParentWidth>
                {({ width }) => {
                    if (!width) return null;

                    const height = 20;

                    const xScale = scaleTime<number>({
                        range: [0, width - 10],
                        domain: extent(data, getDate) as [Date, Date],
                    });

                    const yScale = scaleLinear<number>({
                        range: [height / 2, 5],
                        domain: [0, (max(data, getValue) || 0) as number],
                        nice: true,
                    });

                    return (
                        <svg width={width} height={height}>
                            <defs>
                                <linearGradient id="gradient" x1="0%" y1="0%" x2="100%" y2="100%">
                                    <stop offset="0%" stopColor={GRADIENT_START_COLOR} />
                                    <stop offset="100%" stopColor={GRADIENT_END_COLOR} />
                                </linearGradient>
                            </defs>
                            <MarkerCircle
                                id="marker-circle"
                                fill={GRADIENT_END_COLOR}
                                stroke={MARKER_STROKE_COLOR}
                                strokeWidth={2}
                                size={3}
                            />
                            <LinePath
                                data={data}
                                x={(d: Data) => xScale(getDate(d))}
                                y={(d: Data) => yScale(getValue(d))}
                                curve={curveCatmullRom}
                                markerEnd={markerEnd}
                                stroke={GRADIENT_END_COLOR}
                            />
                        </svg>
                    );
                }}
            </ParentWidth>
        </ChartWrapper>
    );
};
