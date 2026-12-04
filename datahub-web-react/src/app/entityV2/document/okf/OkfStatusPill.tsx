import { Pill, Tooltip } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import type { ColorOptions } from '@components/theme/config';

const STATUS_COLORS = new Map<string, ColorOptions>([
    ['stable', 'green'],
    ['draft', 'yellow'],
    ['deprecated', 'red'],
]);

type Props = {
    status: string;
};

/** The `status` from a document's OKF frontmatter, shown as written. Read-only: the OKF source owns it. */
export default function OkfStatusPill({ status }: Props) {
    const { t } = useTranslation('entity.types');
    return (
        <Tooltip title={t('document.okf.statusTooltip')}>
            <span>
                <Pill
                    label={status}
                    size="sm"
                    variant="filled"
                    color={STATUS_COLORS.get(status.toLowerCase()) ?? 'gray'}
                    dataTestId="okf-status-pill"
                />
            </span>
        </Tooltip>
    );
}
