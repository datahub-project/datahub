import { EntitySidebarTab, EntityTab } from '@app/entityV2/shared/types';
import LiveVersionOnlyNotice from '@app/entityV2/shared/versioning/LiveVersionOnlyNotice';
import { isLiveOnlyModule, replaceLiveOnlyTabs } from '@app/entityV2/shared/versioning/LiveVersionOnlyNotice.utils';

import { DataHubPageModuleType, EntityType } from '@types';

const Original = () => null;

describe('replaceLiveOnlyTabs', () => {
    it('replaces the lineage tab, matched by path as names are translated, and keeps the rest', () => {
        const tabs: EntityTab[] = [
            { name: 'Colonnes', path: 'Columns', component: Original },
            { name: 'Lignage', path: 'Lineage', component: Original },
        ];

        expect(replaceLiveOnlyTabs(tabs).map((tab) => tab.component)).toEqual([Original, LiveVersionOnlyNotice]);
    });

    it('matches sidebar tabs by key', () => {
        const tabs = [
            { name: 'Résumé', key: 'Summary', component: Original },
            { name: 'Lignage', key: 'Lineage', component: Original },
        ] as unknown as EntitySidebarTab[];

        expect(replaceLiveOnlyTabs(tabs).map((tab) => tab.component)).toEqual([Original, LiveVersionOnlyNotice]);
    });
});

describe('isLiveOnlyModule', () => {
    it('covers the assets of a term, which are found by search, but not those a data product stores', () => {
        expect(isLiveOnlyModule(DataHubPageModuleType.Assets, EntityType.GlossaryTerm)).toBe(true);
        expect(isLiveOnlyModule(DataHubPageModuleType.Assets, EntityType.DataProduct)).toBe(false);
        expect(isLiveOnlyModule(DataHubPageModuleType.Lineage, EntityType.DataProduct)).toBe(true);
    });
});
