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
import { CorpUser, Entity, EntityType } from '@types';

export type OkfActor = {
    user: CorpUser;
    /** False when the actor isn't a DataHub user, so `user` only carries the name from the frontmatter. */
    inDataHub: boolean;
};

// A lookup of a missing user still returns its urn and username, but none of its aspects.
function hasProfile(user: CorpUser): boolean {
    return !!(user.properties || user.info || user.editableProperties);
}

/** Resolves an OKF actor (`human:alice`) to their DataHub user, or to a name-only user when there is none. */
export function useOkfActor(actor: string): OkfActor {
    const urn = getOkfActorUserUrn(actor);
    const { data } = useGetUsersQuery({ variables: { urns: urn ? [urn] : [] }, skip: !urn });
    const found = data?.entities?.find(
        (entity): entity is CorpUser => entity?.__typename === 'CorpUser' && (entity as CorpUser).urn === urn,
    );
    if (found && hasProfile(found)) return { user: found, inDataHub: true };

    const name = getOkfActorName(actor);
    return {
        user: { urn: urn ?? `urn:li:corpuser:${name}`, type: EntityType.CorpUser, username: name },
        inDataHub: false,
    };
}

export type OkfReferenceResolver = {
    /** The DataHub entity a value refers to, if any. */
    resolve: (value: string) => Entity | undefined;
    /** True for a value that names an entity (a urn or an OKF id) that DataHub doesn't have, once the lookup is done. */
    isMissing: (value: string) => boolean;
};

/**
 * The DataHub entities the card's values refer to: a urn is that entity, and an OKF id or concept path is the
 * document that declares it. Values with no match, and the document's own ids (`ownIds`), resolve to nothing.
 */
export function useOkfReferences(entries: OkfFrontmatterEntry[], ownIds: string[] = []): OkfReferenceResolver {
    const { okfIds, urns } = useMemo(() => {
        const candidates = getOkfReferenceCandidates(entries);
        return {
            okfIds: candidates.filter((value) => getOkfReferenceKind(value) === 'okf' && !ownIds.includes(value)),
            urns: candidates.filter((value) => getOkfReferenceKind(value) === 'urn'),
        };
    }, [entries, ownIds]);

    const { data, loading: searching } = useGetOkfReferencedDocumentsQuery({
        variables: { ids: okfIds, count: okfIds.length * 2 },
        skip: okfIds.length === 0,
    });

    const documentUrnById = useMemo(() => {
        const byId = new Map<string, string>();
        data?.searchAcrossEntities?.searchResults?.forEach(({ entity }) => {
            if (entity.__typename !== 'Document') return;
            [entity.okfProperties?.declaredId, entity.okfProperties?.conceptId].forEach((id) => {
                if (id && !byId.has(id)) byId.set(id, entity.urn);
            });
        });
        return byId;
    }, [data]);

    const lookupUrns = useMemo(
        () => Array.from(new Set([...urns, ...documentUrnById.values()])),
        [urns, documentUrnById],
    );
    // checkForExistence drops urns that point at nothing, so they stay plain text.
    const { entities, loading: fetching } = useGetEntities(lookupUrns, true, {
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
        if (searching || fetching || ownIds.includes(text) || resolve(text)) return false;
        return urns.includes(text) || (okfIds.includes(text) && isOkfDeclaredId(text));
    };
    return { resolve, isMissing };
}
