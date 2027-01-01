import { describe, expect, it, vi } from 'vitest';

import { PreviewType } from '@app/entityV2/Entity';
import { SchemaFieldEntity } from '@app/entityV2/schemaField/SchemaFieldEntity';

import { EntityType, SchemaFieldEntity as SchemaField } from '@types';

vi.mock('@app/globalEntityRegistryV2', () => ({
    default: {
        getGenericEntityProperties: () => ({ name: 'my_dataset' }),
    },
}));

describe('SchemaFieldEntity', () => {
    describe('getLineageVizConfig', () => {
        it('decodes percent-encoded characters in the field path for the lineage node name', () => {
            const entity = {
                urn: 'urn:li:schemaField:(urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_table,PROD),Revenue %28Net%29)',
                type: EntityType.SchemaField,
                fieldPath: 'Revenue %28Net%29',
                parent: {
                    urn: 'urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_table,PROD)',
                    type: EntityType.Dataset,
                },
            } as unknown as SchemaField;

            const config = new SchemaFieldEntity().getLineageVizConfig(entity);

            expect(config.name).toBe('Revenue (Net)');
            expect(config.expandedName).toBe('my_dataset.Revenue (Net)');
        });
    });

    describe('renderPreview', () => {
        it("hands the preview the schema's own field path next to the shown name", () => {
            const parentUrn = 'urn:li:dataset:(urn:li:dataPlatform:snowflake,my_db.my_table,PROD)';
            const rawFieldPath = '[version=2.0].[type=struct].[type=long].cust_id';
            const entity = {
                urn: `urn:li:schemaField:(${parentUrn},${rawFieldPath})`,
                type: EntityType.SchemaField,
                fieldPath: rawFieldPath,
                parent: { urn: parentUrn, type: EntityType.Dataset },
            } as unknown as SchemaField;

            const preview = new SchemaFieldEntity().renderPreview(PreviewType.SEARCH, entity);

            expect(preview.props.name).toBe('cust_id');
            expect(preview.props.fieldPath).toBe(rawFieldPath);
        });
    });
});
