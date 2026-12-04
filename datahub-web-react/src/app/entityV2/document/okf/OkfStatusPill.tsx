import { Pill, Tooltip } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import type { ColorOptions } from '@components/theme/config';

import { OKF_DEFAULT_STATUS } from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';

// Any other value is not a current status in OKF, so it gets the neutral colour.
const STATUS_COLORS = new Map<string, ColorOptions>([
    ['stable', 'green'],
    ['draft', 'yellow'],
    ['deprecated', 'red'],
]);

type Props = {
    status?: string | null;
};

/**
 * The `status` from a document's OKF frontmatter, shown as written. Read-only: the OKF source owns it.
 * Without a declared status it shows the spec default, outlined so it reads as implied rather than declared.
 */
export default function OkfStatusPill({ status }: Props) {
    const { t } = useTranslation('entity.types');
    const declared = status?.trim();
    const label = declared || OKF_DEFAULT_STATUS;
    return (
        <Tooltip title={declared ? t('document.okf.statusTooltip') : t('document.okf.statusDefaultTooltip')}>
            <span>
                <Pill
                    label={label}
                    size="sm"
                    variant={declared ? 'filled' : 'outline'}
                    color={STATUS_COLORS.get(label.toLowerCase()) ?? 'gray'}
                    dataTestId="okf-status-pill"
                />
            </span>
        </Tooltip>
    );
}
