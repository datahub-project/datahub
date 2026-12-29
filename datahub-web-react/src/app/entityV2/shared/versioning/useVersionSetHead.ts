import useSnapshotsEnabled from '@app/entityV2/shared/versioning/useSnapshotsEnabled';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useGetVersionSetHeadQuery } from '@graphql/versioning.generated';

/**
 * The live entity (HEAD) of a version set, if it has one. Versions are listed newest first and HEAD sorts last, so it
 * is looked up by its label instead of being picked from a page of versions.
 */
export default function useVersionSetHead(versionSetUrn?: string, skip?: boolean) {
    const entityRegistry = useEntityRegistry();
    const snapshotsEnabled = useSnapshotsEnabled();

    const { data, loading } = useGetVersionSetHeadQuery({
        variables: { versionSetUrn: versionSetUrn ?? '' },
        skip: !snapshotsEnabled || !versionSetUrn || !!skip,
    });

    const head = data?.versionSet?.versionsSearch?.searchResults
        ?.map((result) => result.entity)
        .find((entity) => entityRegistry.getGenericEntityProperties(entity.type, entity)?.versionProperties?.isHead);

    return { head, loading };
}
