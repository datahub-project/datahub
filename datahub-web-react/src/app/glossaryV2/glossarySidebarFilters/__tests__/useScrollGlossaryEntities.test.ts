import { act } from '@testing-library/react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import useScrollGlossaryEntities from '@app/glossaryV2/glossarySidebarFilters/useScrollGlossaryEntities';
import { renderHook } from '@utils/test-utils/renderHook';

import { useScrollAcrossEntitiesQuery } from '@graphql/search.generated';
import { EntityType } from '@types';

vi.mock('@graphql/search.generated', () => ({ useScrollAcrossEntitiesQuery: vi.fn() }));
const inView = vi.hoisted(() => ({ value: false }));
vi.mock('react-intersection-observer', () => ({ useInView: () => [vi.fn(), inView.value] }));

const lastScrollId = () => (useScrollAcrossEntitiesQuery as any).mock.lastCall[0].variables.input.scrollId;

describe('useScrollGlossaryEntities', () => {
    beforeEach(() => {
        vi.clearAllMocks();
        inView.value = false;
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

    it('a refetch after loading a later page starts again from the first page', () => {
        const apolloRefetch = vi.fn();
        (useScrollAcrossEntitiesQuery as any).mockReturnValue({
            data: { scrollAcrossEntities: { searchResults: [], nextScrollId: 'page-2' } },
            loading: false,
            refetch: apolloRefetch,
        });
        inView.value = true;
        const { result, rerender } = renderHook(() => useScrollGlossaryEntities({ parentNode: null }));
        rerender();
        expect(lastScrollId()).toBe('page-2');

        inView.value = false;
        act(() => result.current.refetch());

        expect(lastScrollId()).toBeNull();
        expect(apolloRefetch).not.toHaveBeenCalled();
    });

    it('a refetch on the first page reloads it', () => {
        const apolloRefetch = vi.fn();
        (useScrollAcrossEntitiesQuery as any).mockReturnValue({
            data: { scrollAcrossEntities: { searchResults: [] } },
            loading: false,
            refetch: apolloRefetch,
        });
        const { result } = renderHook(() => useScrollGlossaryEntities({ parentNode: null }));

        act(() => result.current.refetch());

        expect(apolloRefetch).toHaveBeenCalledTimes(1);
        expect(lastScrollId()).toBeNull();
    });
});
