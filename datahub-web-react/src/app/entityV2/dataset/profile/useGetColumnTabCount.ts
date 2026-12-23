import { useTranslation } from 'react-i18next';

import { countSchemaFields } from '@app/entityV2/dataset/profile/schema/utils/utils';
import { useGetEntityWithSchema } from '@app/entityV2/shared/tabs/Dataset/Schema/useGetEntitySchema';
import { formatNumberWithoutAbbreviation } from '@app/sharedV2/formatNumber';

// Count and tooltip come from one hook: the schema fetch is no-cache, so a second hook would
// send a second request.
export const useGetColumnTabCount = (): { count?: number; tooltip?: string } => {
    const { t } = useTranslation('entity.types');
    // structuralOnly: this caller only needs the field count; skipping the full metadata
    // query avoids a duplicate network request when SchemaTab is simultaneously mounted.
    const { entityWithSchema, structuralSchemaMetadata, loading } = useGetEntityWithSchema(undefined, true);
    if (loading) return {};
    // entityWithSchema carries the schema only when the entity context already had it (no
    // query fires at all); otherwise structuralOnly means the count comes from the lean
    // structural query, which is all this badge needs.
    const fields = entityWithSchema?.schemaMetadata?.fields?.length
        ? entityWithSchema.schemaMetadata.fields
        : structuralSchemaMetadata?.fields || [];
    // Nested struct/array members are separate fields; the badge counts the columns the table shows
    // and the tooltip adds the total with nested fields, when there are any.
    const { topLevel, total } = countSchemaFields(fields);
    return {
        count: topLevel,
        tooltip:
            total > topLevel
                ? t('dataset.columnTabCountTooltip', {
                      formattedTopLevel: formatNumberWithoutAbbreviation(topLevel),
                      formattedTotal: formatNumberWithoutAbbreviation(total),
                  })
                : undefined,
    };
};
