import { Badge, Pill } from '@components';
import React from 'react';
import styled, { useTheme } from 'styled-components';

import { TermRelationshipGroupKey } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import { coloredIconBackground, coloredIconForeground } from '@app/sharedV2/icons/coloredIconMix';
import { Theme } from '@src/conf/theme/types';

// Each relationship type keeps one color on the tab, the sidebar, the cards and the summary module.
// These theme colors are the same in light and dark mode; the fill and text are tinted against the
// theme the way glossary and tag icons are.
const RELATIONSHIP_COLORS: Record<TermRelationshipGroupKey, keyof Theme['colors']> = {
    IsA: 'colorPickerCobalt',
    HasA: 'chartsSeafoamLow',
    IsRelatedTo: 'colorPickerDarkGreen',
    HasValue: 'colorPickerTangerine',
    IsSynonymOf: 'chartsBlueMedium',
    IsAntonymOf: 'chartsWineMedium',
    TranslatesTo: 'colorPickerBrown',
};

// Only the selected filter is at full strength.
const Toggle = styled.span<{ $faded: boolean }>`
    display: inline-flex;
    opacity: ${(props) => (props.$faded ? 0.45 : 1)};
    transition: opacity 0.15s;

    &:hover {
        opacity: 1;
    }
`;

type Props = {
    label: string;
    /** Omitted for a pill that stands for no one relationship type, such as "All". */
    groupKey?: TermRelationshipGroupKey;
    count?: number;
    size: 'xs' | 'sm';
    dataTestId?: string;
    /** Makes the pill a filter toggle, pressed when `selected`. */
    onClick?: () => void;
    selected?: boolean;
};

export default function RelationshipTypePill({ label, groupKey, count, size, dataTestId, onClick, selected }: Props) {
    const theme = useTheme();
    const color = groupKey ? (theme.colors[RELATIONSHIP_COLORS[groupKey]] as string | undefined) : undefined;
    const pill = (
        <Pill
            label={label}
            size={size}
            variant="filled"
            color="gray"
            customStyle={
                color
                    ? {
                          backgroundColor: coloredIconBackground(color, theme.colors.bg),
                          color: coloredIconForeground(color, theme.colors.text),
                      }
                    : undefined
            }
            clickable={!!onClick}
            onPillClick={onClick && (() => onClick())}
            aria-pressed={onClick ? !!selected : undefined}
            dataTestId={dataTestId}
            customRightIconRenderer={
                count === undefined ? undefined : () => <Badge count={count} size="xs" clickable={false} />
            }
        />
    );
    return onClick ? <Toggle $faded={!selected}>{pill}</Toggle> : pill;
}
