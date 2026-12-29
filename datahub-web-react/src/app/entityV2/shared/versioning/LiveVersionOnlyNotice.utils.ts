import { EntityTabPath } from '@app/entityV2/shared/constants';
import { EntitySidebarTab, EntityTab } from '@app/entityV2/shared/types';
import LiveVersionOnlyNotice from '@app/entityV2/shared/versioning/LiveVersionOnlyNotice';

import { DataHubPageModuleType, EntityType } from '@types';

// These are found through the graph or by search, which don't cover snapshots, so they would look empty.
const LIVE_ONLY_TABS = new Set<string>([
    EntityTabPath.LINEAGE,
    EntityTabPath.RELATED_TERMS,
    EntityTabPath.RELATED_ASSETS,
    EntityTabPath.FEATURES,
    EntityTabPath.QUERIES,
    EntityTabPath.QUALITY,
    EntityTabPath.INCIDENTS,
]);

/** Works on profile tabs, identified by path, and on sidebar tabs, identified by key. */
export function replaceLiveOnlyTabs<T extends EntityTab | EntitySidebarTab>(tabs: T[]): T[] {
    return tabs.map((tab) =>
        LIVE_ONLY_TABS.has('path' in tab ? tab.path : tab.key)
            ? { ...tab, component: LiveVersionOnlyNotice, properties: undefined }
            : tab,
    );
}

/** The same for summary modules. A data product stores its assets itself, so a snapshot keeps them. */
export function isLiveOnlyModule(moduleType: DataHubPageModuleType, entityType: EntityType): boolean {
    if (moduleType === DataHubPageModuleType.Assets) return entityType === EntityType.GlossaryTerm;
    return moduleType === DataHubPageModuleType.Lineage || moduleType === DataHubPageModuleType.RelatedTerms;
}
