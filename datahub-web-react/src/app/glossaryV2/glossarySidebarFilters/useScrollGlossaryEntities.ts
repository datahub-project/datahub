import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useInView } from 'react-intersection-observer';

import { getGlossaryScrollInput } from '@app/glossaryV2/glossarySidebarFilters/getGlossaryScrollInput';
import {
    DEFAULT_GLOSSARY_SIDEBAR_SORT,
    GlossarySidebarSortValue,
} from '@app/glossaryV2/glossarySidebarFilters/glossarySidebarSort';
import { mergeUrnEntities } from '@app/sharedV2/utils/mergeUrnEntities';

import { useScrollAcrossEntitiesQuery } from '@graphql/search.generated';
import { Entity, EntityType } from '@types';

interface Props {
    parentNode?: string | null;
    skip?: boolean;
    sort?: GlossarySidebarSortValue;
    selectedOwnerUrns?: ReadonlyArray<string>;
    selectedTagUrns?: ReadonlyArray<string>;
    selectedDomainUrns?: ReadonlyArray<string>;
    ignoreParentScope?: boolean;
    /** Flat filter mode: name-only sort across nodes + terms. */
    sortTypeBeforeName?: boolean;
}

/**
 * Scroll loader for glossary sidebar tree roots / flat filtered results.
 * Children under an expanded node still use `useGlossaryChildren`.
 */
export default function useScrollGlossaryEntities({
    parentNode = null,
    skip,
    sort = DEFAULT_GLOSSARY_SIDEBAR_SORT,
    selectedOwnerUrns,
    selectedTagUrns,
    selectedDomainUrns,
    ignoreParentScope,
    sortTypeBeforeName = true,
}: Props) {
    const [hasInitialized, setHasInitialized] = useState(false);
    const [data, setData] = useState<Entity[]>([]);
    const [dataUrnsSet, setDataUrnsSet] = useState<Set<string>>(new Set());
    const [scrollId, setScrollId] = useState<string | null>(null);

    const ownerKey = useMemo(
        () => (selectedOwnerUrns ? [...selectedOwnerUrns].sort().join(',') : ''),
        [selectedOwnerUrns],
    );
    const tagKey = useMemo(() => (selectedTagUrns ? [...selectedTagUrns].sort().join(',') : ''), [selectedTagUrns]);
    const domainKey = useMemo(
        () => (selectedDomainUrns ? [...selectedDomainUrns].sort().join(',') : ''),
        [selectedDomainUrns],
    );

    useEffect(() => {
        setData([]);
        setDataUrnsSet(new Set());
        setScrollId(null);
        setHasInitialized(false);
    }, [parentNode, ownerKey, tagKey, domainKey, ignoreParentScope, sort, sortTypeBeforeName]);

    const {
        data: scrollData,
        loading,
        error,
        refetch,
    } = useScrollAcrossEntitiesQuery({
        variables: getGlossaryScrollInput({
            parentNode,
            scrollId,
            sort,
            selectedOwnerUrns,
            selectedTagUrns,
            selectedDomainUrns,
            ignoreParentScope,
            sortTypeBeforeName,
        }),
        skip,
        notifyOnNetworkStatusChange: true,
        fetchPolicy: 'cache-and-network',
    });

    useEffect(() => {
        if (scrollData?.scrollAcrossEntities?.searchResults) {
            const fresh = scrollData.scrollAcrossEntities.searchResults
                .map((r) => r.entity)
                .filter((e) => e.type === EntityType.GlossaryNode || e.type === EntityType.GlossaryTerm);
            // A refetch also refreshes rows already shown, e.g. a group's child count after a term is added to it.
            setData((currData) => mergeUrnEntities(currData, fresh, false));

            const newResults = fresh.filter((e) => !dataUrnsSet.has(e.urn));
            if (newResults.length > 0) {
                setDataUrnsSet((currSet) => {
                    const newSet = new Set(currSet);
                    newResults.forEach((r) => newSet.add(r.urn));
                    return newSet;
                });
            }
            setHasInitialized(true);
        }
    }, [scrollData, dataUrnsSet]);

    const scrollIdRef = useRef(scrollId);
    useEffect(() => {
        scrollIdRef.current = scrollId;
    }, [scrollId]);

    // Refetching at the current scrollId reloads only the last page, so rows from earlier pages would keep
    // stale counts. Go back to the first page; scrolling down then reloads the later pages.
    const refetchFromFirstPage = useCallback(() => {
        if (scrollIdRef.current === null) {
            refetch();
        } else {
            setScrollId(null);
        }
    }, [refetch]);

    const nextScrollId = scrollData?.scrollAcrossEntities?.nextScrollId;
    const [scrollRef, inView] = useInView({ triggerOnce: false });

    useEffect(() => {
        if (!loading && nextScrollId && scrollId !== nextScrollId && inView) {
            setScrollId(nextScrollId);
        }
    }, [inView, nextScrollId, scrollId, loading]);

    return {
        entities: data,
        hasInitialized,
        loading,
        error,
        refetch: refetchFromFirstPage,
        scrollRef,
    };
}
