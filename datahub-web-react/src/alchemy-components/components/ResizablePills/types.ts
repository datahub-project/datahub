import type { PillVariantOptions } from '@components/theme/config';

export interface ResizablePillsProps<T> {
    // Core
    items: T[];
    renderPill: (item: T, index: number) => React.ReactNode;
    getItemWidth: (item: T) => number;

    // Overflow handling (handled inside component)
    /** `hiddenCount` includes the items beyond `items` when `totalCount` is larger. */
    overflowTooltipContent?: (hiddenItems: T[], hiddenCount: number) => React.ReactNode;
    overflowLabel?: (count: number) => string;
    /** The "+N" pill's style; match it to the pills it stands in for. Defaults to outline. */
    overflowVariant?: PillVariantOptions;

    /** The full count when `items` is only the first few (a page of results): the rest count toward "+N". */
    totalCount?: number;

    // Customization
    gap?: number;
    overflowButtonWidth?: number;
    minContainerWidthForOne?: number;

    // Styling
    className?: string;
    style?: React.CSSProperties;

    // Advanced
    keyExtractor?: (item: T) => string;
    debounceMs?: number;
}
