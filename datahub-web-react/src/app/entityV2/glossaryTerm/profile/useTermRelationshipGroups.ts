import { useMemo } from 'react';

import {
    TermRelationshipGroup,
    buildTermRelationshipGroups,
    sumCounts,
    toRelatedTermItems,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import { pageVariables, toServerResults } from '@app/entityV2/glossaryTerm/profile/termRelationshipPages';

import { useGetTermRelationshipPagesQuery } from '@graphql/glossary.generated';

/**
 * A term's relationship groups with their counts, and its first page of relationships. The sidebar,
 * the Related Terms tab, its badge and the summary module all read this one request. Like the
 * term's profile it is asked for once and then kept, until a change to the relationships reloads it.
 */
export default function useTermRelationshipGroups(urn: string) {
    const { data, error, refetch } = useGetTermRelationshipPagesQuery({
        variables: pageVariables(urn, {}),
        skip: !urn,
        fetchPolicy: 'cache-first',
    });

    // Data for a previous term can linger while this one's request is in flight.
    const term = data?.glossaryTerm?.urn === urn ? data.glossaryTerm : undefined;
    const loaded = !urn || !!term;
    const failed = !!error && !loaded;
    const relationships = useMemo(() => toServerResults(term), [term]);

    const groups: TermRelationshipGroup[] = useMemo(
        () => buildTermRelationshipGroups(relationships.facets),
        [relationships],
    );
    const items = useMemo(() => toRelatedTermItems(relationships.relationships, groups), [relationships, groups]);

    return { groups, items, total: sumCounts(groups), loaded, failed, refetch };
}
