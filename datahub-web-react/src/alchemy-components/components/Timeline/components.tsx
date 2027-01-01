import { Timeline as AntdTimeline } from 'antd';
import styled from 'styled-components';

export const StyledAntdTimeline = styled(AntdTimeline)`
    .ant-timeline-item-icon {
        padding: 0;
    }

    /* Alchemy timeline items set no color, so antd would draw its primary color. Brand is the
       correct default for an alchemy timeline. */
    &&& .ant-timeline-item .ant-timeline-item-icon {
        border-color: ${({ theme }) => theme.colors.borderBrand};
        color: ${({ theme }) => theme.colors.iconBrand};
    }

    /* antd 6 builds Timeline on Steps; restore antd 5's item spacing, dot and content alignment,
       and the 1px rail running from the dot to the item's end */
    &&& .ant-timeline-item {
        padding-bottom: 20px;
    }

    &&& .ant-timeline-item-icon {
        margin-top: 0;
    }

    &&& .ant-timeline-item-content {
        position: relative;
        top: -6px;
        margin-top: 0;
    }

    &&& .ant-timeline-item-rail {
        top: 10px;
        bottom: 0;
        border-inline-start-width: 1px;
        border-color: ${({ theme }) => theme.colors.border};
    }
` as typeof AntdTimeline;
