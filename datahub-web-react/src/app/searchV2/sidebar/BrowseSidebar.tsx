import { Dropdown } from '@components';
import { Check } from '@phosphor-icons/react/dist/csr/Check';
import { MenuProps } from 'antd';
import React, { useCallback, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { SEARCH_RESULTS_BROWSE_SIDEBAR_ID } from '@app/onboarding/config/SearchOnboardingConfig';
import { useIsPlatformBrowseMode } from '@app/searchV2/sidebar/BrowseContext';
import {
    BrowseSortOrder,
    BrowseSortProvider,
    useBrowseSortOrder,
    useSetBrowseSortOrder,
} from '@app/searchV2/sidebar/BrowseSortContext';
import EntityBrowse from '@app/searchV2/sidebar/EntityBrowse';
import PlatformBrowse from '@app/searchV2/sidebar/PlatformBrowse';
import HierarchicalBrowseSidebar from '@app/sharedV2/sidebar/HierarchicalBrowseSidebar/HierarchicalBrowseSidebar';
import { TreeContainer } from '@app/sharedV2/sidebar/HierarchicalBrowseSidebar/HierarchicalBrowseSidebar.components';
import {
    SEARCH_BROWSE_SIDEBAR_DEFAULT_WIDTH,
    SEARCH_BROWSE_SIDEBAR_WIDTH_STORAGE_KEY,
} from '@app/sharedV2/sidebar/HierarchicalBrowseSidebar/constants';
import { useShowNavBarRedesign } from '@app/useShowNavBarRedesign';

/**
 * Hides the sidebar entirely when there are no platforms to browse — PlatformBrowse stays mounted so
 * it can un-hide the sidebar when platforms come back. The app shell owns the outer inset in the
 * redesigned nav; the legacy layout still insets from the page edges here.
 */
const SidebarSlot = styled.div<{ $isHidden: boolean; $isShowNavBarRedesign: boolean }>`
    display: ${(props) => (props.$isHidden ? 'none' : 'flex')};
    flex-shrink: 0;
    margin: ${(props) => (props.$isShowNavBarRedesign ? '0' : '12px 0 12px 12px')};
`;

/** Browse rows keep their single-line layout; the shell's tree container owns scrolling. */
const BrowseBody = styled.div`
    white-space: nowrap;
`;

const SortButton = styled.button<{ $isOpen: boolean }>`
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 36px;
    height: 36px;
    padding: 0;
    border: none;
    border-radius: 999px;
    background-color: ${(props) => (props.$isOpen ? props.theme.colors.bgSurface : 'transparent')};
    color: ${(props) => props.theme.colors.icon};
    cursor: pointer;

    &:hover {
        background-color: ${(props) => props.theme.colors.bgSurface};
    }

    &:focus-visible {
        outline: 2px solid ${(props) => props.theme.colors.borderBrand};
        outline-offset: 2px;
    }
`;

const SortTrigger = styled.span`
    display: inline-flex;
    align-items: center;
    justify-content: center;
`;

const MenuLabel = styled.span`
    display: inline-flex;
    align-items: center;
    justify-content: space-between;
    width: 100%;
    gap: 12px;
`;

type Props = {
    visible: boolean;
};

const SORT_MENU_ITEMS: Array<{ key: BrowseSortOrder; label: string }> = [
    { key: BrowseSortOrder.ALPHABETICAL_ASC, label: 'Alphabetical (A-Z)' },
    { key: BrowseSortOrder.ALPHABETICAL_DESC, label: 'Alphabetical (Z-A)' },
    { key: BrowseSortOrder.RECENTLY_USED, label: 'Recently Used' },
];

const SortIcon = () => (
    <svg width="14" height="14" viewBox="0 0 14 14" aria-hidden="true" fill="none">
        <path d="M2 3h10" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
        <path d="M2 7h7" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
        <path d="M2 11h4" stroke="currentColor" strokeWidth="1.5" strokeLinecap="round" />
    </svg>
);

const BrowseSortMenu = () => {
    const { t } = useTranslation('misc');
    const sortOrder = useBrowseSortOrder();
    const setSortOrder = useSetBrowseSortOrder();
    const [isSortMenuOpen, setIsSortMenuOpen] = useState(false);

    const sortMenu: MenuProps = {
        selectable: true,
        selectedKeys: [sortOrder],
        onClick: ({ key }) => {
            setSortOrder(key as BrowseSortOrder);
            setIsSortMenuOpen(false);
        },
        items: SORT_MENU_ITEMS.map((item) => ({
            key: item.key,
            label: (
                <MenuLabel>
                    <span>{item.label}</span>
                    {sortOrder === item.key ? <Check size={14} weight="bold" /> : null}
                </MenuLabel>
            ),
        })),
    };

    return (
        <Dropdown open={isSortMenuOpen} onOpenChange={setIsSortMenuOpen} menu={sortMenu} placement="bottomRight">
            <SortTrigger>
                <SortButton
                    type="button"
                    aria-label={t('sidebarSort.ariaLabel')}
                    aria-haspopup="menu"
                    aria-expanded={isSortMenuOpen}
                    data-testid="browse-sort-toggle"
                    $isOpen={isSortMenuOpen}
                >
                    <SortIcon />
                </SortButton>
            </SortTrigger>
        </Dropdown>
    );
};

/**
 * Search page "Navigate" sidebar: the shared {@link HierarchicalBrowseSidebar} shell (header,
 * collapse, scroll, drag-resize) around the platform / entity browse tree.
 */
const BrowseSidebarContent = ({ visible }: Props) => {
    const { t } = useTranslation('search');
    const isPlatformBrowseMode = useIsPlatformBrowseMode();
    const isShowNavBarRedesign = useShowNavBarRedesign();
    const [isCollapsed, setIsCollapsed] = useState(false);
    const [isHidden, setIsHidden] = useState(false);

    const hideSidebar = useCallback(() => {
        setIsHidden(true);
        setIsCollapsed(true);
    }, []);
    const unhideSidebar = useCallback(() => setIsHidden(false), []);
    const expand = useCallback(() => setIsCollapsed(false), []);

    const renderBrowse = (collapsed: boolean) => (
        <BrowseBody id={SEARCH_RESULTS_BROWSE_SIDEBAR_ID}>
            {isPlatformBrowseMode ? (
                <PlatformBrowse
                    collapsed={collapsed}
                    expand={expand}
                    visible={visible}
                    hideSidebar={hideSidebar}
                    unhideSidebar={unhideSidebar}
                />
            ) : (
                <EntityBrowse visible={visible} />
            )}
        </BrowseBody>
    );

    return (
        <SidebarSlot $isHidden={isHidden} $isShowNavBarRedesign={isShowNavBarRedesign}>
            <HierarchicalBrowseSidebar
                title={t('sidebar.navigate')}
                isCollapsed={isCollapsed}
                onToggleCollapsed={() => setIsCollapsed((prev) => !prev)}
                headerActions={<BrowseSortMenu />}
                id="browse-v2"
                dataTestId="browse-v2-results"
                collapseButtonTestId="browse-v2-toggle"
                defaultWidth={SEARCH_BROWSE_SIDEBAR_DEFAULT_WIDTH}
                widthStorageKey={SEARCH_BROWSE_SIDEBAR_WIDTH_STORAGE_KEY}
            >
                {/* Render prop keeps the browse tree mounted across collapse; collapsed, the
                    platform rows render as an icon-only column. */}
                {({ isCollapsed: collapsed }) =>
                    collapsed ? <TreeContainer $isCollapsed>{renderBrowse(true)}</TreeContainer> : renderBrowse(false)
                }
            </HierarchicalBrowseSidebar>
        </SidebarSlot>
    );
};

const BrowseSidebar = ({ visible }: Props) => {
    return (
        <BrowseSortProvider>
            <BrowseSidebarContent visible={visible} />
        </BrowseSortProvider>
    );
};

export default BrowseSidebar;
