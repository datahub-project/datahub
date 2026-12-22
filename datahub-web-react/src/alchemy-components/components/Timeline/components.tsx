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

    .ant-timeline-item-rail {
        border-inline-start-width: 1px;
        border-color: ${({ theme }) => theme.colors.border};
    }
` as typeof AntdTimeline;
