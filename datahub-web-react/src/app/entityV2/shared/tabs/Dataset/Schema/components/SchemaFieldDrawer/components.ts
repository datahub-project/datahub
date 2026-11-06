import { Divider } from '@components';
import styled from 'styled-components';

// Solid unless the caller asks for dashed (callers elsewhere pass `dashed` / `type`).
export const StyledDivider = styled(Divider).attrs((props: { dashed?: boolean }) => ({
    dashed: props.dashed ?? false,
}))``;
