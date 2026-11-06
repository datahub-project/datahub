import { Pill } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';

export function PrimaryKeyLabel() {
    const { t } = useTranslation('entity.profile.schema');
    return (
        <Pill label={t('constraintLabels.primaryKey')} variant="outline" color="primary" size="sm" clickable={false} />
    );
}

export function ForeignKeyLabel() {
    const { t } = useTranslation('entity.profile.schema');
    return (
        <Pill label={t('constraintLabels.foreignKey')} variant="outline" color="green" size="sm" clickable={false} />
    );
}

export function PartitioningKeyLabel() {
    const { t } = useTranslation('entity.profile.schema');
    return (
        <Pill
            label={t('constraintLabels.partitionKey')}
            variant="outline"
            color="primary"
            size="sm"
            clickable={false}
        />
    );
}

export default function NullableLabel() {
    const { t } = useTranslation('entity.profile.schema');
    return <Pill label={t('constraintLabels.nullable')} variant="outline" color="gray" size="sm" clickable={false} />;
}
