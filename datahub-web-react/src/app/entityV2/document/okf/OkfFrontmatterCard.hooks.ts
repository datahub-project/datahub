import { useMemo } from 'react';

import {
    OkfFrontmatterEntry,
    getOkfActorName,
    getOkfActorUserUrn,
    getOkfReferenceCandidates,
    getOkfReferenceKind,
    isOkfDeclaredId,
} from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';
import { useGetEntities } from '@app/sharedV2/useGetEntities';

import { useGetOkfReferencedDocumentsQuery } from '@graphql/document.generated';
import { useGetUsersQuery } from '@graphql/user.generated';
import { CorpUser, Entity, EntityType, OkfBundle } from '@types';

export type OkfActor = {
    user: CorpUser;
    /** False when the actor isn't a DataHub user, so `user` only carries the name from the frontmatter. */
    inDataHub: boolean;
    /** True once the lookup has answered. While loading, or if it failed, we can't say they aren't in DataHub. */
    checked: boolean;
};

// A lookup of a missing user still returns its urn and username, but none of its aspects.
function hasProfile(user: CorpUser): boolean {
    return !!(user.properties || user.info || user.editableProperties);
}

/** Resolves an OKF actor (`human:alice`) to their DataHub user, or to a name-only user when there is none. */
export function useOkfActor(actor: string): OkfActor {
    const urn = getOkfActorUserUrn(actor);
    const { data, loading, error } = useGetUsersQuery({ variables: { urns: urn ? [urn] : [] }, skip: !urn });
    const found = data?.entities?.find(
        (entity): entity is CorpUser => entity?.__typename === 'CorpUser' && (entity as CorpUser).urn === urn,
    );
    if (found && hasProfile(found)) return { user: found, inDataHub: true, checked: true };

    const name = getOkfActorName(actor);
    return {
        user: { urn: urn ?? `urn:li:corpuser:${name}`, type: EntityType.CorpUser, username: name },
        inDataHub: false,
        checked: !urn || (!loading && !error),
    };
}

export type OkfReferenceResolver = {
    /** The DataHub entity a value refers to, if any. */
    resolve: (value: string) => Entity | undefined;
    /** True for a value that names an entity (a urn or an OKF id) that DataHub doesn't have, once the lookups succeeded. */
    isMissing: (value: string) => boolean;
};

/**
 * The DataHub entities the card's values refer to: a urn is that entity, and an OKF id or concept path is the
 * document in the same bundle that declares it (ids are only unique within a bundle). Values with no match, and the document's own ids (`ownIds`), resolve to nothing.
 */
export function useOkfReferences(
    entries: OkfFrontmatterEntry[],
    bundle?: OkfBundle | null,
    ownIds: string[] = [],
): OkfReferenceResolver {
    const { okfIds, urns } = useMemo(() => {
        const candidates = getOkfReferenceCandidates(entries);
        return {
            okfIds: candidates.filter((value) => getOkfReferenceKind(value) === 'okf' && !ownIds.includes(value)),
            urns: candidates.filter((value) => getOkfReferenceKind(value) === 'urn'),
        };
    }, [entries, ownIds]);

    const {
        data,
        loading: searching,
        error: searchError,
    } = useGetOkfReferencedDocumentsQuery({
        variables: {
            ids: okfIds,
            bundleLocation: bundle?.location ?? '',
            bundleRootPath: bundle?.rootPath ?? '',
            count: okfIds.length * 2,
        },
        // Without a bundle there is nothing to scope the ids to, so they aren't looked up.
        skip: okfIds.length === 0 || !bundle?.location,
    });

    const documentUrnById = useMemo(() => {
        const byId = new Map<string, string>();
        data?.searchAcrossEntities?.searchResults?.forEach(({ entity }) => {
            if (entity.__typename !== 'Document') return;
            const match = entity.okfProperties?.bundle;
            if (match?.location !== bundle?.location || match?.rootPath !== bundle?.rootPath) return;
            [entity.okfProperties?.declaredId, entity.okfProperties?.conceptId].forEach((id) => {
                if (id && !byId.has(id)) byId.set(id, entity.urn);
            });
        });
        return byId;
    }, [data, bundle?.location, bundle?.rootPath]);

    const lookupUrns = useMemo(
        () => Array.from(new Set([...urns, ...documentUrnById.values()])),
        [urns, documentUrnById],
    );
    // checkForExistence drops urns that point at nothing, so they stay plain text.
    const {
        entities,
        loading: fetching,
        error: fetchError,
    } = useGetEntities(lookupUrns, true, {
        skipLineage: true,
        skipSiblingsSearch: true,
    });
    const entityByUrn = useMemo(() => new Map(entities.map((entity) => [entity.urn, entity])), [entities]);

    const resolve = (value: string) => {
        const text = value.trim();
        if (ownIds.includes(text)) return undefined;
        return entityByUrn.get(documentUrnById.get(text) ?? text);
    };
    const isMissing = (value: string) => {
        const text = value.trim();
        // A lookup that is still running or failed can't show that something is missing.
        if (searching || fetching || searchError || fetchError) return false;
        if (ownIds.includes(text) || resolve(text)) return false;
        return urns.includes(text) || (!!bundle?.location && okfIds.includes(text) && isOkfDeclaredId(text));
    };
    return { resolve, isMissing };
}
