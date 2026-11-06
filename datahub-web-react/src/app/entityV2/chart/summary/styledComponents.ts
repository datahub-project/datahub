import { Divider, Heading, Text } from '@components';
import styled from 'styled-components';

export const MainSection = styled.div`
    display: flex;
    flex-direction: column;
`;

export const SummaryHeader = styled(Text).attrs({ type: 'span', size: 'xl', weight: 'medium', color: 'text' })`
    margin-bottom: 20px;
`;

export const VerticalDivider = styled(Divider).attrs({ type: 'vertical' })`
    align-self: stretch;
    height: auto;
    margin: 0 20px;
`;

export const StyledTitle = styled(Heading).attrs({ type: 'h3', size: 'md', weight: 'bold', color: 'text' })`
    display: flex;
    align-items: center;
    margin-bottom: 12px;
`;
