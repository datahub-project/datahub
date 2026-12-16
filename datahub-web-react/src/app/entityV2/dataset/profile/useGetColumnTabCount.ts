import { countTopLevelFields } from '@app/entityV2/dataset/profile/schema/utils/utils';
import { useGetEntityWithSchema } from '@app/entityV2/shared/tabs/Dataset/Schema/useGetEntitySchema';

export const useGetColumnTabCount = () => {
    // structuralOnly: this caller only needs the field count; skipping the full metadata
    // query avoids a duplicate network request when SchemaTab is simultaneously mounted.
    const { entityWithSchema, structuralSchemaMetadata, loading } = useGetEntityWithSchema(undefined, true);
    if (loading) return undefined;
    // entityWithSchema carries the schema only when the entity context already had it (no
    // query fires at all); otherwise structuralOnly means the count comes from the lean
    // structural query, which is all this badge needs.
    const fields = entityWithSchema?.schemaMetadata?.fields?.length
        ? entityWithSchema.schemaMetadata.fields
        : structuralSchemaMetadata?.fields || [];
    // Nested struct/array members are separate fields; count the columns the table shows.
    return countTopLevelFields(fields);
};
