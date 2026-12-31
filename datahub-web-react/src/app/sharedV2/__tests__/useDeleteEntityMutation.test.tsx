import { MockedProvider, MockedResponse } from '@apollo/client/testing';
import { act } from '@testing-library/react';
import React from 'react';
import { describe, expect, it } from 'vitest';

import { useDeleteEntityMutation } from '@app/sharedV2/deleteUtils';
import { renderHook } from '@utils/test-utils/renderHook';

import { BatchUpdateSoftDeletedDocument } from '@graphql/mutations.generated';
import { DeleteTagDocument } from '@graphql/tag.generated';
import { EntityType } from '@types';

const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,my_db.events,PROD)';
const TAG_URN = 'urn:li:tag:pii';

function renderDeleteHook(type: EntityType, mocks: MockedResponse[] = []) {
    return renderHook((entityType: EntityType) => useDeleteEntityMutation(entityType), {
        initialProps: type,
        wrapper: ({ children }) => (
            <MockedProvider mocks={mocks} addTypename={false}>
                {children}
            </MockedProvider>
        ),
    });
}

describe('useDeleteEntityMutation', () => {
    it('keeps the same hooks when the entity type changes between deletable and not deletable', () => {
        const { result, rerender } = renderDeleteHook(EntityType.Dataset);
        expect(result.current).toBeDefined();

        // A search result row reused for another entity type rerenders the same component.
        expect(() => rerender(EntityType.DataFlow)).not.toThrow();
        expect(result.current).toBeUndefined();

        expect(() => rerender(EntityType.Tag)).not.toThrow();
        expect(result.current).toBeDefined();
    });

    it('soft-deletes a dataset', async () => {
        let called = false;
        const { result } = renderDeleteHook(EntityType.Dataset, [
            {
                request: {
                    query: BatchUpdateSoftDeletedDocument,
                    variables: { input: { urns: [DATASET_URN], deleted: true } },
                },
                result: () => {
                    called = true;
                    return { data: { batchUpdateSoftDeleted: true } };
                },
            },
        ]);

        await act(async () => {
            await result.current?.(DATASET_URN);
        });
        expect(called).toBe(true);
    });

    it('deletes other types by urn', async () => {
        let called = false;
        const { result } = renderDeleteHook(EntityType.Tag, [
            {
                request: { query: DeleteTagDocument, variables: { urn: TAG_URN } },
                result: () => {
                    called = true;
                    return { data: { deleteTag: true } };
                },
            },
        ]);

        await act(async () => {
            await result.current?.(TAG_URN);
        });
        expect(called).toBe(true);
    });
});
