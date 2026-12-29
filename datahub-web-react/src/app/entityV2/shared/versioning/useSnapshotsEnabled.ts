import { useAppConfig } from '@src/app/useAppConfig';

/** Snapshot UI needs entity versioning and the snapshot feature on. */
export default function useSnapshotsEnabled(): boolean {
    const { entityVersioningEnabled, entitySnapshottingEnabled } = useAppConfig().config.featureFlags;
    return !!entityVersioningEnabled && !!entitySnapshottingEnabled;
}
