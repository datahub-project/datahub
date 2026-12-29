import i18next from 'i18next';

interface VersionLabelSource {
    isHead?: boolean | null;
    version?: { versionTag?: string | null } | null;
}

/** The label shown for a version. The live entity of a snapshot set stores the tag "HEAD" and reads "Live". */
export function getVersionLabel(versionProperties?: VersionLabelSource | null): string | undefined {
    if (versionProperties?.isHead) return i18next.t('entity.shared.versioning:live');
    return versionProperties?.version?.versionTag ?? undefined;
}
