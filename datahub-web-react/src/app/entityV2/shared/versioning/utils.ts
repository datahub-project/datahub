import i18next from 'i18next';

import { GenericEntityProperties } from '@app/entityV2/shared/types';

import { Entity, Maybe, VersionSet } from '@types';

/** The parts of an entity's version properties that its label is made from. */
export type VersionLabelProperties = {
    version?: Maybe<{ versionTag?: Maybe<string> }>;
    isLatest?: Maybe<boolean>;
    isHead?: Maybe<boolean>;
};

/** The label shown for a version. The live entity of a snapshot set stores the tag "HEAD" and reads "Live". */
export function getVersionLabel(versionProperties?: Maybe<VersionLabelProperties>): string | undefined {
    if (versionProperties?.isHead) return i18next.t('entity.shared.versioning:live');
    return versionProperties?.version?.versionTag ?? undefined;
}

/** The live entity of a snapshot set. A viewer who may not see it gets it without version properties. */
export function getLiveVersion(versionSet?: Maybe<VersionSet>): Entity | undefined {
    const head = versionSet?.head;
    return (head as Maybe<GenericEntityProperties>)?.versionProperties?.isHead ? (head ?? undefined) : undefined;
}
