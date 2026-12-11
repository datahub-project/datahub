import { NavBarMenuItemTypes, NavBarMenuItems } from '@app/homeV2/layout/navBarRedesign/types';

/**
 * Settings routes with no sidebar entry of their own, mapped to the entry that gates them.
 * `SearchRoutes` already sends `/settings/policies` to `/settings/permissions/policies` before this
 * page mounts, so the mapping matters only if that redirect goes away.
 */
const GATING_MENU_KEYS: Record<string, string> = {
    policies: 'permissions',
};

type SettingsMenuEntry = {
    key: string;
    link?: string;
    isHidden: boolean;
};

/** The sidebar's entries in order. An entry in a hidden group counts as hidden. */
function getMenuEntries(menu: NavBarMenuItems): SettingsMenuEntry[] {
    return menu.items.flatMap((item) => {
        if (item.type !== NavBarMenuItemTypes.Group) {
            return [{ key: item.key, link: item.link, isHidden: !!item.isHidden }];
        }
        return (item.items ?? []).map((child) => ({
            key: child.key,
            link: child.link,
            isHidden: !!item.isHidden || !!child.isHidden,
        }));
    });
}

/**
 * The settings paths without a visible sidebar entry. The sidebar hides a page from users without its
 * privilege, or when its feature is off, so the page's route must not render for them either. A path
 * with no sidebar entry at all stays closed too: a page whose key does not match its path fails for
 * everyone instead of opening for everyone.
 */
export function getHiddenSettingsPaths(paths: string[], menu: NavBarMenuItems): Set<string> {
    const visibleKeys = new Set(
        getMenuEntries(menu)
            .filter((entry) => !entry.isHidden)
            .map((entry) => entry.key),
    );
    return new Set(paths.filter((path) => !visibleKeys.has(GATING_MENU_KEYS[path] ?? path)));
}

/** The link of the first page the sidebar shows, where a hidden settings path sends the user. */
export function getFirstVisibleSettingsLink(menu: NavBarMenuItems): string | undefined {
    return getMenuEntries(menu).find((entry) => !entry.isHidden && entry.link)?.link;
}
