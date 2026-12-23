import { act } from '@testing-library/react';

import useDataProductRoots from '@app/marketplace/useDataProductRoots';
import { renderHook } from '@utils/test-utils/renderHook';

const mockUseScrollDataProductsQuery = vi.fn();

vi.mock('react-intersection-observer', () => ({
    useInView: () => [vi.fn(), false],
}));

vi.mock('@graphql/marketplaceBrowse.generated', () => ({
    useScrollDataProductsQuery: () => mockUseScrollDataProductsQuery(),
}));

function scrollResult(urns: string[]) {
    return {
        scrollAcrossEntities: {
            nextScrollId: null,
            searchResults: urns.map((urn) => ({ entity: { __typename: 'DataProduct', urn } })),
        },
    };
}

describe('useDataProductRoots', () => {
    const refetch = vi.fn();

    beforeEach(() => {
        vi.clearAllMocks();
        mockUseScrollDataProductsQuery.mockReturnValue({
            data: scrollResult(['urn:li:dataProduct:a']),
            loading: false,
            error: undefined,
            refetch,
        });
    });

    it('keeps existing rows while a refetch is loading, then replaces them with the fresh page', () => {
        const { result, rerender } = renderHook(() => useDataProductRoots());
        expect(result.current.data.map((p) => p.urn)).toEqual(['urn:li:dataProduct:a']);

        mockUseScrollDataProductsQuery.mockReturnValue({
            data: scrollResult(['urn:li:dataProduct:a']),
            loading: true,
            error: undefined,
            refetch,
        });
        act(() => {
            result.current.refetch();
        });
        rerender();

        expect(refetch).toHaveBeenCalled();
        expect(result.current.data.map((p) => p.urn)).toEqual(['urn:li:dataProduct:a']);

        mockUseScrollDataProductsQuery.mockReturnValue({
            data: scrollResult(['urn:li:dataProduct:a', 'urn:li:dataProduct:b']),
            loading: false,
            error: undefined,
            refetch,
        });
        rerender();

        expect(result.current.data.map((p) => p.urn)).toEqual(['urn:li:dataProduct:a', 'urn:li:dataProduct:b']);
    });
});
