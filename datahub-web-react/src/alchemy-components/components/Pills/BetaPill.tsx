import React from 'react';
import { useTranslation } from 'react-i18next';

import { Pill } from '@components/components/Pills/Pill';

/**
 * The translated "Beta" label, for components that take a pill label as a string
 * (e.g. `Tab.pillLabel`, nav bar badges) rather than a node.
 */
export function useBetaLabel(): string {
    const { t } = useTranslation('alchemy');
    return t('pill.beta');
}

export type BetaPillProps = {
    className?: string;
    /** Unset by default: several Beta pills can share a screen, so a fixed id would not be unique. */
    dataTestId?: string;
};

/** Marks a feature as Beta. Always xs + primary so every Beta marker looks the same. */
export function BetaPill({ className, dataTestId }: BetaPillProps) {
    const label = useBetaLabel();
    return (
        <Pill
            label={label}
            size="xs"
            color="primary"
            variant="filled"
            clickable={false}
            className={className}
            dataTestId={dataTestId}
        />
    );
}
