import { EntityMenuItems, getAvailableMenuItems } from '@app/entityV2/shared/EntityDropdown/EntityMenuActions';
import { GenericEntityProperties } from '@app/entityV2/shared/types';

describe('getAvailableMenuItems', () => {
    const menuItems = new Set([EntityMenuItems.SHARE, EntityMenuItems.DELETE, EntityMenuItems.ANNOUNCE]);
    const entityWith = (isSnapshot: boolean) =>
        ({ versionProperties: { isSnapshot } }) as unknown as GenericEntityProperties;

    it('keeps only the items that do not change a snapshot', () => {
        expect([...getAvailableMenuItems(menuItems, entityWith(true))]).toEqual([EntityMenuItems.SHARE]);
    });

    it('keeps every item of a live entity', () => {
        expect(getAvailableMenuItems(menuItems, entityWith(false))).toEqual(menuItems);
    });
});
