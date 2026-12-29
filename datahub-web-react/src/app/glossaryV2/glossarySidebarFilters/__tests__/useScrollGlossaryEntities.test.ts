import { beforeEach, describe, expect, it, vi } from 'vitest';

import useScrollGlossaryEntities from '@app/glossaryV2/glossarySidebarFilters/useScrollGlossaryEntities';
import { renderHook } from '@utils/test-utils/renderHook';

import { useScrollAcrossEntitiesQuery } from '@graphql/search.generated';
import { EntityType } from '@types';

vi.mock('@graphql/search.generated', () => ({ useScrollAcrossEntitiesQuery: vi.fn() }));
vi.mock('react-intersection-observer', () => ({ useInView: () => [vi.fn(), false] }));

describe('useScrollGlossaryEntities', () => {
    beforeEach(() => {
        vi.clearAllMocks();
    });

    it('a refetch refreshes a group already in the list, such as its child count', () => {
        const group = (termsCount: number) => ({
            urn: 'urn:li:glossaryNode:parent',
            type: EntityType.GlossaryNode,
            childrenCount: { termsCount, nodesCount: 0 },
        });
        const page = (termsCount: number) => ({
            data: { scrollAcrossEntities: { searchResults: [{ entity: group(termsCount) }] } },
            loading: false,
        });
        (useScrollAcrossEntitiesQuery as any).mockReturnValue(page(0));
        const { result, rerender } = renderHook(() => useScrollGlossaryEntities({ parentNode: null }));
        expect((result.current.entities[0] as any).childrenCount.termsCount).toBe(0);

        (useScrollAcrossEntitiesQuery as any).mockReturnValue(page(2));
        rerender();

        expect(result.current.entities).toHaveLength(1);
        expect((result.current.entities[0] as any).childrenCount.termsCount).toBe(2);
    });
});
