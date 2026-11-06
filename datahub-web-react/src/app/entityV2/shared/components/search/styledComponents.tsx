import styled from 'styled-components';

import { Input, Text } from '@src/alchemy-components';

export const StyledInput = styled(Input)`
    width: auto;
`;

export const MatchLabelText = styled(Text).attrs({ type: 'span', size: 'sm', color: 'textSecondary' })`
    padding: 4px 4px;
`;

export const SearchContainer = styled.div`
    position: relative;
    flex: auto;
    display: flex;
    flex-grow: 0;
    align-items: start;
    white-space: nowrap;
    flex-direction: column;
`;
