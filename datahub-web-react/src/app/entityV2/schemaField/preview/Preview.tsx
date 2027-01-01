import { Rows } from '@phosphor-icons/react/dist/csr/Rows';
import React from 'react';

import { IconStyleType, PreviewType } from '@app/entityV2/Entity';
import SchemaFieldParentLine from '@app/entityV2/schemaField/preview/SchemaFieldParentLine';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import DefaultPreviewCard from '@app/previewV2/DefaultPreviewCard';
import { useShowSchemaFieldParentInSearch } from '@app/useAppConfig';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { capitalizeFirstLetterOnly } from '@src/app/sharedV2/textUtil';

import { EntityType, Owner } from '@types';

export const Preview = ({
    data,
    datasetUrn,
    name,
    fieldPath,
    description,
    owners,
    previewType,
    parent,
}: {
    data: GenericEntityProperties | null;
    datasetUrn: string;
    name: string;
    /** The schema's own (v2) field path, for deep links to the column. */
    fieldPath?: string | null;
    description?: string | null;
    owners?: Array<Owner> | null;
    previewType: PreviewType;
    parent?: GenericEntityProperties;
}): JSX.Element => {
    const entityRegistry = useEntityRegistry();
    const showParentLine = useShowSchemaFieldParentInSearch();

    const url = `${entityRegistry.getEntityUrl(EntityType.Dataset, datasetUrn)}/${encodeURIComponent(
        'Columns',
    )}?schemaFilter=${encodeURIComponent(name)}`;

    return (
        <DefaultPreviewCard
            data={data}
            entityType={EntityType.SchemaField}
            platform={parent?.platform?.properties?.displayName || capitalizeFirstLetterOnly(parent?.platform?.name)}
            logoUrl={parent?.platform?.properties?.logoUrl || ''}
            previewType={previewType}
            url={url}
            name={name ?? ''}
            subtitle={
                showParentLine ? (
                    <SchemaFieldParentLine fieldPath={name} rawFieldPath={fieldPath} parent={parent} />
                ) : undefined
            }
            urn={datasetUrn}
            description={description ?? ''}
            owners={owners}
            logoComponent={<Rows size={20} color="currentColor" />}
            type="Column"
            typeIcon={entityRegistry.getIcon(EntityType.SchemaField, 14, IconStyleType.ACCENT)}
        />
    );
};
