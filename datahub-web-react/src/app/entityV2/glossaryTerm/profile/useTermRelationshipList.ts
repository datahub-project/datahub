import { useCallback, useMemo, useState } from 'react';

import {
    RELATED_TERMS_PAGE_SIZE,
    TermRelationshipGroup,
    toRelatedTermItems,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import {
    PageCounts,
    pageVariables,
    pagesWithMore,
    toServerResults,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipPages';

import { useGetTermRelationshipPagesQuery } from '@graphql/glossary.generated';

const NO_LATER_PAGES: PageCounts = {};

type Options = {
    /** Every group the term has, with its count over all of the term's relationships. */
    allGroups: TermRelationshipGroup[];
    /** The group to list. Every group when omitted. */
    group?: TermRelationshipGroup;
};

/**
 * A term's relationships, a page at a time: of one group or all of them. `groups` are the term's
 * groups with their counts.
 */
export default function useTermRelationshipList(urn: string, { allGroups, group }: Options) {
    // A later page is asked for by asking for more of each type and direction that has more. What was
    // asked for is kept for the term and group it was asked for.
    const listKey = `${urn}|${group?.key ?? ''}`;
    const [later, setLater] = useState({ listKey, counts: NO_LATER_PAGES });
    const counts = later.listKey === listKey ? later.counts : NO_LATER_PAGES;
    // Without later pages this is the request every view shares, which is asked for once.
    const isSharedRequest = counts === NO_LATER_PAGES;
    const { data, previousData, error, loading, refetch } = useGetTermRelationshipPagesQuery({
        variables: pageVariables(urn, counts),
        skip: !urn,
        fetchPolicy: isSharedRequest ? 'cache-first' : 'cache-and-network',
        notifyOnNetworkStatusChange: true,
    });
    // The loaded pages stay listed while the next one loads.
    const latest = data ?? previousData;
    const term = latest?.glossaryTerm?.urn === urn ? latest.glossaryTerm : undefined;
    const results = useMemo(() => toServerResults(term), [term]);

    const listedGroups = useMemo(() => (group ? [group] : allGroups), [group, allGroups]);
    const pagesToLoad = useMemo(
        () =>
            pagesWithMore(
                term,
                listedGroups.map(({ key }) => key),
            ),
        [term, listedGroups],
    );

    const loadMore = useCallback(() => {
        // After a failed page, the same page is asked for again.
        if (error) {
            refetch();
            return;
        }
        if (!pagesToLoad.length) return;
        const next = { ...counts };
        pagesToLoad.forEach((alias) => {
            next[alias] = (counts[alias] ?? RELATED_TERMS_PAGE_SIZE) + RELATED_TERMS_PAGE_SIZE;
        });
        setLater({ listKey, counts: next });
    }, [error, refetch, pagesToLoad, counts, listKey]);

    const items = useMemo(() => toRelatedTermItems(results.relationships, listedGroups), [results, listedGroups]);

    return {
        items,
        groups: allGroups,
        loading: !!urn && !term && !error,
        failed: !!error && !term,
        loadingMore: loading && !!term,
        loadMoreFailed: !!error && !!term,
        hasMore: pagesToLoad.length > 0,
        loadMore,
    };
}
