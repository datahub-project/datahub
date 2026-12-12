import { Pill, Tooltip } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import type { ColorOptions } from '@components/theme/config';

import { OKF_DEFAULT_STATUS, toOkfTitleCase } from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';

// Statuses the OKF spec defines. Any other value is not a current status: neutral colour, generic explanation.
const STATUS_COLORS = new Map<string, ColorOptions>([
    ['stable', 'green'],
    ['draft', 'yellow'],
    ['deprecated', 'red'],
]);

type Props = {
    status?: string | null;
};

/**
 * The `status` from a document's OKF frontmatter. Read-only: the OKF source owns it. Without a declared status
 * it shows the spec default, outlined so it reads as implied rather than declared.
 */
export default function OkfStatusPill({ status }: Props) {
    const { t } = useTranslation('entity.types');
    const declared = status?.trim();
    const shown = declared || OKF_DEFAULT_STATUS;
    const key = shown.toLowerCase();
    const isKnown = STATUS_COLORS.has(key);
    let tooltip: string;
    if (!declared) {
        tooltip = t('document.okf.statusTooltip.default');
    } else if (isKnown) {
        tooltip = t(`document.okf.statusTooltip.${key}`);
    } else {
        tooltip = t('document.okf.statusTooltip.other', { status: declared });
    }
    return (
        <Tooltip title={tooltip}>
            <span>
                <Pill
                    // Known statuses get Title Case like the rest of the page; any other value is shown as written.
                    label={isKnown ? toOkfTitleCase(shown) : shown}
                    size="sm"
                    variant={declared ? 'filled' : 'outline'}
                    color={STATUS_COLORS.get(key) ?? 'gray'}
                    clickable={false}
                    dataTestId="okf-status-pill"
                />
            </span>
        </Tooltip>
    );
}
