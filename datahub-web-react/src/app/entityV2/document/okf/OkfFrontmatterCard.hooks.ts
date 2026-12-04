import { getOkfActorName, getOkfActorUserUrn } from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';

import { useGetUsersQuery } from '@graphql/user.generated';
import { CorpUser, EntityType } from '@types';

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
