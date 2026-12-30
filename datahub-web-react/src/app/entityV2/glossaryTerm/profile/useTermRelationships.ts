import { useCallback, useMemo, useState } from 'react';

import {
    RELATED_TERMS_PAGE_SIZE,
    RelatedTermKey,
    relatedTermsCountVariables,
} from '@app/entityV2/glossaryTerm/profile/relatedTermsQuery';
import {
    TERM_RELATIONSHIPS,
    TermRelationshipGroupKey,
    toTermRelationships,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';

import { useGetRelatedTermsQuery } from '@graphql/glossary.generated';

/**
 * A glossary term's relationships, grouped by type. Every view of them shares this one request: the
 * first page of each type, and more of a type only after `loadMore`.
 */
export default function useTermRelationships(urn: string, options: { skip?: boolean } = {}) {
    const [loadedCounts, setLoadedCounts] = useState<{
        urn: string;
        counts: Partial<Record<RelatedTermKey, number>>;
    }>({ urn: '', counts: {} });
    const counts = useMemo(() => (loadedCounts.urn === urn ? loadedCounts.counts : {}), [loadedCounts, urn]);

    const { data, loading, error, refetch } = useGetRelatedTermsQuery({
        variables: { urn, ...relatedTermsCountVariables(counts) },
        skip: !urn || options.skip,
        fetchPolicy: 'cache-and-network',
        notifyOnNetworkStatusChange: true,
    });

    // The query stays mounted across terms; a cached payload for the previous term is not this one.
    const term = data?.glossaryTerm?.urn === urn ? data.glossaryTerm : null;
    const { groups, items } = useMemo(() => toTermRelationships(term), [term]);

    /** Asks for another page of the given type, or of every type that has more. */
    const loadMore = useCallback(
        (groupKey?: TermRelationshipGroupKey) => {
            const keys = TERM_RELATIONSHIPS.filter(
                (relationship) =>
                    (!groupKey || relationship.key === groupKey) &&
                    groups.some((group) => group.key === relationship.key && group.hasMore),
            ).flatMap((relationship) => [relationship.outgoing, relationship.incoming]);
            if (!keys.length) return;
            const next = { ...counts };
            keys.forEach((key) => {
                next[key] = (counts[key] ?? RELATED_TERMS_PAGE_SIZE) + RELATED_TERMS_PAGE_SIZE;
            });
            setLoadedCounts({ urn, counts: next });
        },
        [counts, groups, urn],
    );

    return {
        groups,
        items,
        total: groups.reduce((sum, group) => sum + group.count, 0),
        loaded: !!term,
        loading,
        failed: !!error && !term,
        loadMore,
        refetch,
    };
}
