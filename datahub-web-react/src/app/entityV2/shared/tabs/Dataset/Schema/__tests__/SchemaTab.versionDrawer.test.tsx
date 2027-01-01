/**
 * Switching schema version closes the column drawer, which would otherwise stay open over the schema header's
 * controls. A `?highlightedPath=` link must keep its column open while the version list loads.
 */
import { MockedProvider } from '@apollo/client/testing';
import { render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { vi } from 'vitest';

import { SchemaTab } from '@app/entityV2/shared/tabs/Dataset/Schema/SchemaTab';
import { TabRenderType } from '@app/entityV2/shared/types';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:postgres,petshop.public.pet_orders,PROD)';

const mockVersioning = { selectedVersion: '', isLatest: true };
const mockSchema = {
    fields: [{ fieldPath: 'pet_name', type: 'STRING', nativeDataType: 'varchar', nullable: false, recursive: false }],
};

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: () => ({ urn: DATASET_URN, entityType: 'DATASET', entityData: null }),
    useRefetch: () => vi.fn(),
    useMutationUrn: () => DATASET_URN,
    useBaseEntity: () => ({}),
    useRouteToTab: () => vi.fn(),
}));

vi.mock('@app/entityV2/shared/tabs/Dataset/Schema/useGetEntitySchema', () => ({
    useGetEntityWithSchema: () => ({
        entityWithSchema: { schemaMetadata: mockSchema, editableSchemaMetadata: null },
        loading: false,
        fullMetadataLoading: false,
        refetch: vi.fn(),
    }),
}));

vi.mock('@app/entityV2/shared/tabs/Dataset/Schema/useSchemaVersioning', () => ({
    default: () => ({ ...mockVersioning, versionList: [], schema: mockSchema }),
}));

vi.mock('@app/entityV2/dataset/profile/schema/components/SchemaHeader', () => ({ default: () => null }));

vi.mock('@app/entityV2/shared/tabs/Dataset/Schema/SchemaTable', () => ({
    default: ({ expandedDrawerFieldPath }: { expandedDrawerFieldPath: string | null }) => (
        <div data-testid="schema-table" data-open-column={expandedDrawerFieldPath ?? ''} />
    ),
}));

const Tab = () => (
    <MockedProvider mocks={[]} addTypename={false}>
        <TestPageContainer initialEntries={[`/dataset/${DATASET_URN}/Columns?highlightedPath=pet_name`]}>
            <SchemaTab renderType={TabRenderType.DEFAULT} />
        </TestPageContainer>
    </MockedProvider>
);

describe('SchemaTab column drawer and schema version', () => {
    it('keeps a linked column open when the version list loads, and closes it when the version changes', async () => {
        const { rerender } = render(<Tab />);
        expect(screen.getByTestId('schema-table')).toHaveAttribute('data-open-column', 'pet_name');

        mockVersioning.selectedVersion = '1.0.0';
        rerender(<Tab />);
        expect(screen.getByTestId('schema-table')).toHaveAttribute('data-open-column', 'pet_name');

        mockVersioning.selectedVersion = '0.0.0';
        mockVersioning.isLatest = false;
        rerender(<Tab />);
        await waitFor(() => expect(screen.getByTestId('schema-table')).toHaveAttribute('data-open-column', ''));
    });
});
