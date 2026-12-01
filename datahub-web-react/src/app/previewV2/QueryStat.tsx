import { Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

import { formatNumber } from '@app/sharedV2/formatNumber';

interface Props {
    queryCountLast30Days?: number | null;
}

const QueryStat = ({ queryCountLast30Days }: Props) => {
    const { t } = useTranslation('entity.preview');
    return (
        <Text type="div" size="sm" color="textTertiary">
            {t('queriesCount', {
                count: queryCountLast30Days ?? 0,
                formattedCount: formatNumber(queryCountLast30Days),
            })}
        </Text>
    );
};

export default QueryStat;
