import { ArrowLineLeft } from '@phosphor-icons/react/dist/csr/ArrowLineLeft';
import { ArrowLineRight } from '@phosphor-icons/react/dist/csr/ArrowLineRight';
import { Bank } from '@phosphor-icons/react/dist/csr/Bank';
import { Bell } from '@phosphor-icons/react/dist/csr/Bell';
import { Funnel } from '@phosphor-icons/react/dist/csr/Funnel';
import { House } from '@phosphor-icons/react/dist/csr/House';
import { ShieldCheck } from '@phosphor-icons/react/dist/csr/ShieldCheck';
import { Sparkle } from '@phosphor-icons/react/dist/csr/Sparkle';
import { Stack } from '@phosphor-icons/react/dist/csr/Stack';
import { Star } from '@phosphor-icons/react/dist/csr/Star';
import { ToggleRight } from '@phosphor-icons/react/dist/csr/ToggleRight';
import { Users } from '@phosphor-icons/react/dist/csr/Users';
import { UsersThree } from '@phosphor-icons/react/dist/csr/UsersThree';
import { Wrench } from '@phosphor-icons/react/dist/csr/Wrench';
import React, { Suspense, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Redirect, Route, Switch, matchPath, useLocation, useRouteMatch } from 'react-router';
import styled from 'styled-components';

import useGetLogoutHandler from '@app/auth/useGetLogoutHandler';
import { useUserContext } from '@app/context/useUserContext';
import NavBarMenu from '@app/homeV2/layout/navBarRedesign/NavBarMenu';
import { NavBarMenuItemTypes, NavBarMenuItems } from '@app/homeV2/layout/navBarRedesign/types';
import { getPlacementRoutes, useMFEConfigFromBackend } from '@app/mfeframework/mfeConfigLoader';
import { getMfeMenuItems } from '@app/mfeframework/mfeNavBarMenuUtils';
import { getFirstVisibleSettingsLink, getHiddenSettingsPaths } from '@app/settingsV2/SettingsPage.utils';
import { useCanManageMcpServers } from '@app/settingsV2/platform/ai/mcpServers/hooks/useCanManageMcpServers';
import { DEFAULT_PATH, PATHS } from '@app/settingsV2/settingsPaths';
import { SuspenseBlock } from '@app/sharedV2/SuspenseBlock';
import { PAGE_GAP_PX } from '@app/sharedV2/layouts/constants';
import { useAppConfig } from '@app/useAppConfig';
import { useShowNavBarRedesign } from '@app/useShowNavBarRedesign';
import { Button } from '@src/alchemy-components';

const COLLAPSED_NAV_WIDTH = 72;

const PageContainer = styled.div`
    display: flex;
    overflow: auto;
    flex: 1;
    border-radius: ${(props) => props.theme.styles['border-radius-navbar-redesign']};
    /* The app shell insets the page; the settings nav and content sit a page gap apart like other panels. */
    gap: ${PAGE_GAP_PX}px;
`;

const NavBarContainer = styled.div<{ $isCollapsed: boolean }>`
    box-sizing: border-box;
    padding: ${(props) => (props.$isCollapsed ? '16px 12px' : '20px 20px')};
    padding-right: 8px;
    background-color: ${(props) => props.theme.colors.bg};
    display: flex;
    flex-direction: column;
    border-radius: ${(props) => props.theme.styles['border-radius-navbar-redesign']};
    box-shadow: ${(props) => props.theme.colors.shadowSm};
    align-items: ${(props) => (props.$isCollapsed ? 'center' : 'start')};
    overflow: auto;
    width: ${(props) => (props.$isCollapsed ? `${COLLAPSED_NAV_WIDTH}px` : '20%')};
    min-width: ${(props) => (props.$isCollapsed ? `${COLLAPSED_NAV_WIDTH}px` : '180px')};
    transition:
        width 180ms ease-out,
        min-width 180ms ease-out,
        padding 180ms ease-out;
`;

const NavBarHeader = styled.div`
    margin-bottom: 4px;
    display: flex;
    width: 100%;
    align-items: center;
    justify-content: space-between;
`;

const NavBarHeaderMain = styled.div<{ $isCollapsed: boolean }>`
    display: ${(props) => (props.$isCollapsed ? 'none' : 'flex')};
    flex-direction: column;
`;

const NavBarTitle = styled.div`
    font-size: 16px;
    font-weight: 700;
    color: ${(props) => props.theme.colors.text};
    margin-bottom: 0;
`;

const NavBarSubTitle = styled.div`
    font-size: 14px;
    color: ${(props) => props.theme.colors.textSecondary};
    margin-bottom: 8px;
`;

const NavBarHeaderActions = styled.div<{ $isCollapsed: boolean }>`
    display: flex;
    align-items: center;
    gap: 8px;
    width: ${(props) => (props.$isCollapsed ? '100%' : 'auto')};
    justify-content: ${(props) => (props.$isCollapsed ? 'center' : 'flex-end')};
`;

const NavBarDivider = styled.div`
    width: 100%;
    height: 1px;
    margin: 4px 0 12px 0;
    background-color: ${(props) => props.theme.colors.border};
`;

const NavBarMenuContainer = styled.div<{ $isCollapsed: boolean }>`
    padding-bottom: ${(props) => (props.$isCollapsed ? '0' : '8px')}; // Adds space below nav bar items on overflow.
    width: 100%;
`;

const ContentContainer = styled.div`
    border-radius: ${(props) => props.theme.styles['border-radius-navbar-redesign']};
    flex: 1;
    display: flex;
    overflow: auto;
    background-color: ${(props) => props.theme.colors.bg};
    box-shadow: ${(props) => props.theme.colors.shadowSm};
`;

const fillIcon = (icon: React.ReactElement<{ weight?: string }>) => React.cloneElement(icon, { weight: 'fill' });

const SettingsPageContent = () => {
    const { t } = useTranslation('settings.page');
    const { path, url } = useRouteMatch();
    // At `/settings/` the match keeps the slash; without trimming it, links would read `/settings//views`.
    const settingsUrl = url.replace(/\/+$/, '');
    const { pathname } = useLocation();
    const [isCollapsed, setIsCollapsed] = useState(false);
    const subscriptionsEnabled = false;
    const me = useUserContext();
    const isShowNavBarRedesign = useShowNavBarRedesign();
    const { config, loaded: configLoaded } = useAppConfig();

    const mfeConfig = useMFEConfigFromBackend();
    const extensionRoutes = getPlacementRoutes(mfeConfig, 'settings');
    const extensionItems = mfeConfig ? getMfeMenuItems(mfeConfig, 'settings') : [];
    const subRoutes = PATHS.map((p) => p.path.replace('/', ''));
    const currPathName = pathname.replace(path, '');
    const trimmedPathName = currPathName.endsWith('/') ? pathname.slice(0, pathname.length - 1) : currPathName;
    const splitPathName = trimmedPathName.split('/');
    const providedPath = splitPathName[1];
    const activePath = subRoutes.includes(providedPath) ? providedPath : DEFAULT_PATH.path.replace('/', '');

    const isViewsEnabled = config?.viewsConfig?.enabled;
    const isPoliciesEnabled = config?.policiesConfig?.enabled;
    const isIdentityManagementEnabled = config?.identityManagementConfig?.enabled;
    const { readOnlyModeEnabled } = config.featureFlags;

    const showViews = isViewsEnabled || false;
    const showPolicies = (isPoliciesEnabled && me && me?.platformPrivileges?.managePolicies) || false;
    const showUsersGroups = (isIdentityManagementEnabled && me && me?.platformPrivileges?.manageIdentities) || false;
    const showOwnershipTypes = me && me?.platformPrivileges?.manageOwnershipTypes;
    const showEnvironments =
        !!config.featureFlags.customFabricTypesEnabled && !!me?.platformPrivileges?.manageCustomFabricTypes;
    const showHomePagePosts = me && me?.platformPrivileges?.manageGlobalAnnouncements && !readOnlyModeEnabled;
    const showAccessTokens = me && me?.platformPrivileges?.generatePersonalAccessTokens;
    const showFeatures = me?.platformPrivileges?.manageIngestion; // TODO: Add feature flag for this
    const showAiSettings = useCanManageMcpServers();

    // Menu Items based on PATHS
    const menuItems: NavBarMenuItems = {
        items: [
            ...extensionItems,
            // Personal Section
            {
                type: NavBarMenuItemTypes.Group,
                title: t('nav.personal'),
                key: 'personal',
                items: [
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.views'),
                        key: 'views',
                        link: `${settingsUrl}/views`,
                        isHidden: !showViews,
                        icon: <Funnel />,
                        selectedIcon: fillIcon(<Funnel />),
                    },
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.myNotifications'),
                        key: 'personal-notifications',
                        link: `${settingsUrl}/personal-notifications`,
                        isHidden: !subscriptionsEnabled,
                        icon: <Bell />,
                        selectedIcon: fillIcon(<Bell />),
                    },
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.mySubscriptions'),
                        key: 'personal-subscriptions',
                        link: `${settingsUrl}/personal-subscriptions`,
                        isHidden: !subscriptionsEnabled,
                        icon: <Star />,
                        selectedIcon: fillIcon(<Star />),
                    },
                ],
            },
            // Developer Section
            {
                type: NavBarMenuItemTypes.Group,
                title: t('nav.developer'),
                key: 'developer',
                items: [
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.accessTokens'),
                        key: 'tokens',
                        link: `${settingsUrl}/tokens`,
                        isHidden: !showAccessTokens,
                        icon: <ShieldCheck />,
                        selectedIcon: fillIcon(<ShieldCheck />),
                    },
                ],
            },
            // Access Section
            {
                type: NavBarMenuItemTypes.Group,
                title: t('nav.access'),
                key: 'access',
                items: [
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.usersGroups'),
                        key: 'identities',
                        link: `${settingsUrl}/identities`,
                        isHidden: !showUsersGroups,
                        icon: <UsersThree />,
                        selectedIcon: fillIcon(<UsersThree />),
                    },
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.permissions'),
                        key: 'permissions',
                        link: `${settingsUrl}/permissions`,
                        isHidden: !showPolicies,
                        icon: <Bank />,
                        selectedIcon: fillIcon(<Bank />),
                    },
                ],
            },
            // Platform Section
            {
                type: NavBarMenuItemTypes.Group,
                title: t('nav.platform'),
                key: 'platform',
                items: [
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.ai'),
                        key: 'ai',
                        link: `${settingsUrl}/ai`,
                        isHidden: !showAiSettings,
                        icon: <Sparkle />,
                        selectedIcon: fillIcon(<Sparkle />),
                    },
                ],
            },
            // Manage Section
            {
                type: NavBarMenuItemTypes.Group,
                title: t('nav.manage'),
                key: 'manage',
                items: [
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.features'),
                        key: 'features',
                        link: `${settingsUrl}/features`,
                        isHidden: !showFeatures,
                        icon: <ToggleRight />,
                        selectedIcon: fillIcon(<ToggleRight />),
                    },
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.homePage'),
                        key: 'posts',
                        link: `${settingsUrl}/posts`,
                        isHidden: !showHomePagePosts,
                        icon: <House />,
                        selectedIcon: fillIcon(<House />),
                    },
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.ownershipTypes'),
                        key: 'ownership',
                        link: `${settingsUrl}/ownership`,
                        isHidden: !showOwnershipTypes,
                        icon: <Users />,
                        selectedIcon: fillIcon(<Users />),
                    },
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.environments'),
                        key: 'environments',
                        link: `${settingsUrl}/environments`,
                        isHidden: !showEnvironments,
                        icon: <Stack />,
                        selectedIcon: fillIcon(<Stack />),
                    },
                ],
            },
            // Preferences Section
            {
                type: NavBarMenuItemTypes.Group,
                title: t('nav.preferences'),
                key: 'preferences',
                items: [
                    {
                        type: NavBarMenuItemTypes.Item,
                        title: t('nav.appearance'),
                        key: 'preferences',
                        link: `${settingsUrl}/preferences`,
                        icon: <Wrench />,
                        selectedIcon: fillIcon(<Wrench />),
                    },
                ],
            },
        ],
    };

    // Until the user and the app config load, the sidebar hides every gated page, so a redirect
    // before then would send an admin away from a page they can open.
    const accessLoaded = me.loaded && configLoaded;
    const hiddenPaths = getHiddenSettingsPaths(
        PATHS.map((p) => p.path),
        menuItems,
    );
    // Micro frontend entries lead the sidebar but load on their own schedule, so landing on the first
    // of them would depend on which loaded first. Land on the first built-in page instead.
    const extensionKeys = new Set(extensionItems.map((item) => item.key));
    const builtInMenuItems = { items: menuItems.items.filter((item) => !extensionKeys.has(item.key)) };
    const landingLink = getFirstVisibleSettingsLink(builtInMenuItems) ?? `${settingsUrl}/${DEFAULT_PATH.path}`;

    const handleLogout = useGetLogoutHandler();
    const handleToggleCollapse = () => {
        setIsCollapsed((current) => !current);
    };
    const toggleSidebarLabel = isCollapsed ? t('nav.expandSidebar') : t('nav.collapseSidebar');

    return (
        <PageContainer>
            {/* Sidebar with NavBarMenu */}
            <NavBarContainer $isCollapsed={isCollapsed}>
                <NavBarHeader>
                    <NavBarHeaderMain $isCollapsed={isCollapsed}>
                        <NavBarTitle>{t('title')}</NavBarTitle>
                        <NavBarSubTitle>{t('subTitle')}</NavBarSubTitle>
                    </NavBarHeaderMain>
                    <NavBarHeaderActions $isCollapsed={isCollapsed}>
                        {!isShowNavBarRedesign && !isCollapsed && (
                            <a href="/logOut">
                                <Button
                                    variant="outline"
                                    color="red"
                                    onClick={handleLogout}
                                    data-testid="log-out-menu-item"
                                >
                                    {t('logOut')}
                                </Button>
                            </a>
                        )}
                        <Button
                            variant="text"
                            color="gray"
                            size="lg"
                            isCircle
                            type="button"
                            onClick={handleToggleCollapse}
                            aria-label={toggleSidebarLabel}
                            title={toggleSidebarLabel}
                            icon={{ icon: isCollapsed ? ArrowLineRight : ArrowLineLeft }}
                        />
                    </NavBarHeaderActions>
                </NavBarHeader>
                <NavBarDivider />
                <NavBarMenuContainer $isCollapsed={isCollapsed}>
                    <NavBarMenu
                        isCollapsed={isCollapsed}
                        selectedKey={
                            extensionItems
                                .filter((item) => item.link && matchPath(pathname, { path: item.link }))
                                .sort((a, b) => (b.link?.length ?? 0) - (a.link?.length ?? 0))[0]?.key ?? activePath
                        }
                        menu={menuItems}
                        iconSize={16}
                    />
                </NavBarMenuContainer>
            </NavBarContainer>
            {/* Main Content */}
            <ContentContainer>
                <Switch>
                    <Route exact path={path}>
                        {accessLoaded ? <Redirect to={landingLink} /> : <SuspenseBlock />}
                    </Route>
                    {PATHS.map((p) => (
                        <Route
                            path={`${path}/${p.path}`}
                            key={p.path}
                            render={() => {
                                // A page the sidebar hides stays closed when its URL is typed.
                                if (hiddenPaths.has(p.path)) {
                                    return accessLoaded ? <Redirect to={landingLink} /> : <SuspenseBlock />;
                                }
                                return <Suspense fallback={<SuspenseBlock />}>{p.content}</Suspense>;
                            }}
                        />
                    ))}
                    {extensionRoutes}
                </Switch>
            </ContentContainer>
        </PageContainer>
    );
};

export const SettingsPage = () => {
    return (
        <Suspense fallback={<SuspenseBlock />}>
            <SettingsPageContent />
        </Suspense>
    );
};
