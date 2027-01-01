import { describe, expect, it } from 'vitest';

import { NavBarMenuItemTypes, NavBarMenuItems } from '@app/homeV2/layout/navBarRedesign/types';
import { getFirstVisibleSettingsLink, getHiddenSettingsPaths } from '@app/settingsV2/SettingsPage.utils';

function item(key: string, isHidden?: boolean) {
    return { type: NavBarMenuItemTypes.Item as const, title: key, key, link: `/settings/${key}`, icon: null, isHidden };
}

function menu(groups: { key: string; isHidden?: boolean; items: ReturnType<typeof item>[] }[]): NavBarMenuItems {
    return { items: groups.map((group) => ({ type: NavBarMenuItemTypes.Group, ...group })) };
}

describe('getHiddenSettingsPaths', () => {
    it('lists the paths whose sidebar entry is hidden or missing', () => {
        const settingsMenu = menu([{ key: 'access', items: [item('identities', true), item('views')] }]);

        expect(getHiddenSettingsPaths(['identities', 'views', 'no-entry'], settingsMenu)).toEqual(
            new Set(['identities', 'no-entry']),
        );
    });

    it('gates the policies route, which has no entry of its own, on the permissions entry', () => {
        const hidden = menu([{ key: 'access', items: [item('permissions', true)] }]);
        const shown = menu([{ key: 'access', items: [item('permissions')] }]);

        expect(getHiddenSettingsPaths(['permissions', 'policies'], hidden)).toEqual(
            new Set(['permissions', 'policies']),
        );
        expect(getHiddenSettingsPaths(['permissions', 'policies'], shown)).toEqual(new Set());
    });

    it('hides every entry of a hidden group', () => {
        const settingsMenu = menu([{ key: 'platform', isHidden: true, items: [item('sso'), item('integrations')] }]);

        expect(getHiddenSettingsPaths(['sso', 'integrations'], settingsMenu)).toEqual(new Set(['sso', 'integrations']));
    });

    it('reads entries placed outside any group', () => {
        const settingsMenu: NavBarMenuItems = { items: [item('tokens', true), item('views')] };

        expect(getHiddenSettingsPaths(['tokens', 'views'], settingsMenu)).toEqual(new Set(['tokens']));
        expect(getFirstVisibleSettingsLink(settingsMenu)).toBe('/settings/views');
    });
});

describe('getFirstVisibleSettingsLink', () => {
    it('skips hidden entries and hidden groups', () => {
        const settingsMenu = menu([
            { key: 'personal', items: [item('views', true)] },
            { key: 'platform', isHidden: true, items: [item('sso')] },
            { key: 'preferences', items: [item('preferences')] },
        ]);

        expect(getFirstVisibleSettingsLink(settingsMenu)).toBe('/settings/preferences');
    });
});
