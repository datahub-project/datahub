import React from 'react';

/** Item for the tab switcher chrome only (no panel content). */
export type TabButtonItem = {
    key: string;
    label: React.ReactNode;
    dataTestId?: string;
    /** Disabled tabs render greyed out and ignore clicks. */
    disabled?: boolean;
    /** Shown on hover, including when the tab is disabled (e.g. to explain why). */
    tooltip?: React.ReactNode;
};

/** Full tab used by `ButtonTabs` (chrome + lazily kept panel content). */
export type Tab = TabButtonItem & {
    content: React.ReactNode;
};

export type TabButtonsFit = 'fill' | 'hug';

/** `sm` is a compact 26px-tall switch that fits beside 32px controls such as filter chips. */
export type TabButtonsSize = 'sm' | 'md';

export type TabButtonsProps = {
    tabs: TabButtonItem[];
    activeTab: string | undefined;
    onTabClick: (key: string) => void;
    /**
     * `fill` — tabs stretch equally (text switches in forms / lineage).
     * `hug` — tabs size to content (icon-only switches like schema raw/table).
     */
    fit?: TabButtonsFit;
    size?: TabButtonsSize;
    className?: string;
    'data-testid'?: string;
    'aria-label'?: string;
};

export type ButtonTabsProps = {
    tabs: Tab[];
    defaultKey?: string;
    onTabClick?: (key: string) => void;
    fit?: TabButtonsFit;
    className?: string;
    /** Fill the parent's height and let the active panel shrink, so panel content can scroll internally. */
    fillHeight?: boolean;
};
