import { X } from '@phosphor-icons/react/dist/csr/X';
import { Tabs as AntTabs, TabsProps } from 'antd';
import React, { ComponentType, ReactNode, useCallback, useEffect, useRef, useState } from 'react';
import styled from 'styled-components';

import { Icon } from '@components/components/Icon';
import { Menu } from '@components/components/Menu';
import { ItemType } from '@components/components/Menu/types';
import { OverflowText } from '@components/components/OverflowText';
import { Pill } from '@components/components/Pills';
import { Tooltip } from '@components/components/Tooltip';

import { removeRuntimePath } from '@utils/runtimeBasePath';

const ScrollableTabsContainer = styled.div<{ $maxHeight?: string }>`
    max-height: ${({ $maxHeight }) => $maxHeight || '100%'};
    overflow-y: auto;
    height: 100%;
    position: relative;
`;

const StyledTabsPrimary = styled(AntTabs)<{
    $navMarginBottom?: number;
    $navMarginTop?: number;
    $navMarginLeft?: number;
    $navMarginRight?: number;
    $containerHeight?: 'full' | 'auto';
    $addPaddingLeft?: boolean;
    $hideTabsHeader: boolean;
    $scrollable?: boolean;
    $stickyHeader?: boolean;
    $hideNavOperations?: boolean;
    $tabBorderRadius?: string;
}>`
    ${({ $scrollable, $containerHeight }) => {
        if (!$scrollable) {
            if ($containerHeight === 'full') {
                return 'height: 100%;';
            }
            return 'flex: 1;';
        }
        return '';
    }}
    ${({ $scrollable }) => !$scrollable && 'overflow: hidden;'}
    .ant-tabs-tab {
        padding: 8px 0;
        font-size: 14px;
        ${({ $tabBorderRadius }) => $tabBorderRadius && `border-radius: ${$tabBorderRadius};`};
    }

    /* Matches the .ant-tabs .ant-tabs-tab:hover specificity so the colour holds on hover */
    && .ant-tabs-tab {
        color: ${(props) => props.theme.colors.textSecondary};
    }

    ${({ $addPaddingLeft }) =>
        $addPaddingLeft
            ? `
            .ant-tabs-tab,
            .ant-tabs-tab + .ant-tabs-tab {
                margin-left: 16px;
            }
            `
            : `
            .ant-tabs-tab + .ant-tabs-tab {
                margin-left: 16px;
            }
        `}
    ${({ $hideTabsHeader }) =>
        $hideTabsHeader &&
        `
            .ant-tabs-nav {
                display: none;
            }
        `}
    ${(props) =>
        props.$stickyHeader &&
        `
            .ant-tabs-nav {
                position: sticky;
                top: 0;
                z-index: 10;
                background-color: ${props.theme.colors.bg};
            }
        `}
    .ant-tabs-tab.ant-tabs-tab-active .ant-tabs-tab-btn {
        color: ${(props) => props.theme.colors.textBrand};
        font-weight: 600;
    }

    .ant-tabs-ink-bar {
        background-color: ${(props) => props.theme.colors.buttonFillBrand};
    }

    .ant-tabs-content-holder {
        display: flex;
    }

    .ant-tabs-tabpane {
        height: 100%;
    }

    .ant-tabs-nav {
        margin-bottom: ${(props) => props.$navMarginBottom ?? 8}px;
        margin-top: ${(props) => props.$navMarginTop ?? 0}px;
        margin-left: ${(props) => props.$navMarginLeft ?? 0}px;
        margin-right: ${(props) => props.$navMarginRight ?? 0}px;
    }

    ${({ $hideNavOperations }) =>
        $hideNavOperations &&
        `
            .ant-tabs-nav-operations {
                display: none !important;
            }
        `}
`;

const StyledTabsSecondary = styled(AntTabs)<{
    $navMarginBottom?: number;
    $navMarginTop?: number;
    $navMarginLeft?: number;
    $navMarginRight?: number;
    $containerHeight?: 'full' | 'auto';
    $addPaddingLeft?: boolean;
    $hideTabsHeader: boolean;
    $scrollable?: boolean;
    $stickyHeader?: boolean;
    $hideNavOperations?: boolean;
    $tabBorderRadius?: string;
}>`
    ${(props) =>
        props.$containerHeight === 'full'
            ? `
        height: 100%;
    `
            : `
        flex: 1;
    `}
    overflow: hidden;

    .ant-tabs-tab {
        padding: 8px 8px;
        border-radius: ${({ $tabBorderRadius }) => $tabBorderRadius || '4px'};
        font-size: 14px;
    }

    /* Matches the .ant-tabs .ant-tabs-tab:hover specificity so the colour holds on hover */
    && .ant-tabs-tab {
        color: ${(props) => props.theme.colors.textSecondary};
    }

    ${({ $addPaddingLeft }) =>
        $addPaddingLeft
            ? `
            .ant-tabs-tab,
            .ant-tabs-tab + .ant-tabs-tab {
                margin-left: 8px;
            }
            `
            : `
            .ant-tabs-tab + .ant-tabs-tab {
                margin-left: 8px;
            }
        `}
    ${({ $hideTabsHeader }) =>
        $hideTabsHeader &&
        `
            .ant-tabs-nav {
                display: none;
            }
        `}
    .ant-tabs-tab-active {
        background-color: ${(props) => props.theme.colors.bgSurfaceBrand}80;
    }

    .ant-tabs-tab.ant-tabs-tab-active .ant-tabs-tab-btn {
        color: ${(props) => props.theme.colors.textBrand};
        font-weight: 600;
    }

    .ant-tabs-ink-bar {
        background-color: transparent;
    }

    .ant-tabs-content-holder {
        display: flex;
    }

    .ant-tabs-tabpane {
        height: 100%;
    }

    .ant-tabs-nav {
        margin-bottom: ${(props) => props.$navMarginBottom ?? 0}px;
        margin-top: ${(props) => props.$navMarginTop ?? 0}px;
        margin-left: ${(props) => props.$navMarginLeft ?? 0}px;
        margin-right: ${(props) => props.$navMarginRight ?? 0}px;

        &::before {
            display: none;
        }
    }

    ${({ $stickyHeader, theme }) =>
        $stickyHeader &&
        `
            .ant-tabs-nav::before {
                display: none;
            }
    
            .ant-tabs-nav-wrap::before {
                display: none;
            }

            .ant-tabs-nav-list::after {
                content: '';
                position: absolute;
                bottom: 0;
                left: 0;
                right: 0;
                height: 1px;
                background-color: ${theme.colors.border};
            }
        `}

    ${({ $addPaddingLeft, $stickyHeader }) =>
        $addPaddingLeft &&
        $stickyHeader &&
        `
            .ant-tabs-nav-list::after {
                left: 16px;
            }
        `}

    ${({ $hideNavOperations }) =>
        $hideNavOperations &&
        `
            .ant-tabs-nav-operations {
                display: none !important;
            }
        `}
`;

const TabViewWrapper = styled.div<{ $disabled?: boolean; $width?: string; $maxWidth?: string; $minWidth?: string }>`
    display: flex;
    align-items: center;
    gap: 4px;
    ${({ $disabled, theme }) => $disabled && `color: ${theme.colors.textDisabled};`}
    ${({ $width }) => $width && `width: ${$width};`}
    ${({ $maxWidth }) => $maxWidth && `max-width: ${$maxWidth};`}
    ${({ $minWidth }) => $minWidth && `min-width: ${$minWidth};`}
`;

const CloseButtonContainer = styled.div`
    position: relative;
    width: 0;
`;

const CloseButtonAbsoluteContainer = styled.div`
    position: absolute;
    opacity: 0;
    top: 50%;
    right: -14px; // 14px - icon size
    transform: translateY(-50%);

    ${TabViewWrapper}:hover & {
        opacity: 1;
    }
`;

// display: contents keeps the tab label's layout identical to an unwrapped one.
const ContextMenuWrapper = styled.div`
    display: contents;
`;

const StyledOverflowText = styled(OverflowText)<{ $minWidth?: string }>`
    max-width: 100%;
    // 18px - icon size (14px) and gap (4px)
    ${({ $minWidth }) => $minWidth && `min-width: calc(${$minWidth} - 18px);`}

    ${TabViewWrapper}:hover & {
        max-width: calc(100% - 14px);
    }
`;

interface CloseButtonProps {
    onClose?: () => void;
}

function CloseButton({ onClose }: CloseButtonProps) {
    const onClick = useCallback(
        (e: React.MouseEvent) => {
            e.stopPropagation();
            e.preventDefault();
            onClose?.();
        },
        [onClose],
    );

    return (
        <CloseButtonContainer>
            <CloseButtonAbsoluteContainer
                // Prevent activation of a tab as it's starting to scroll
                // to the new active tab and breaking closing a tab
                onMouseDown={(e) => {
                    e.stopPropagation();
                    e.preventDefault();
                }}
                onClick={onClick}
            >
                <Icon icon={X} size="md" />
            </CloseButtonAbsoluteContainer>
        </CloseButtonContainer>
    );
}

interface TabViewProps {
    tab: Tab;
    width?: string;
    maxWidth?: string;
    minTabWidth?: string;
    onClose?: () => void;
}

function TabView({ tab, width, maxWidth, minTabWidth, onClose }: TabViewProps) {
    // Mounted only while open so that tabs nobody right-clicks never render a dropdown.
    const [isMenuOpen, setIsMenuOpen] = useState(false);
    const hasContextMenu = !!tab.contextMenuItems?.length;

    const onContextMenu = useCallback((e: React.MouseEvent) => {
        e.preventDefault();
        setIsMenuOpen(true);
    }, []);

    // The menu overlay is a React portal, so its clicks bubble up to the tab and would
    // otherwise select it. Clicks on the tab itself land inside the wrapper and pass through.
    const onMenuClick = useCallback((e: React.MouseEvent) => {
        if (!e.currentTarget.contains(e.target as Node)) e.stopPropagation();
    }, []);

    const content = (
        <TabViewWrapper
            id={tab.id}
            $disabled={tab.disabled}
            $width={width}
            $maxWidth={maxWidth}
            $minWidth={minTabWidth}
            data-testid={tab.dataTestId}
            onContextMenu={hasContextMenu ? onContextMenu : undefined}
        >
            {tab.closable ? <StyledOverflowText text={tab.name} $minWidth={minTabWidth} /> : tab.name}
            {!!tab.count && <Pill label={`${tab.count}`} size="xs" color="primary" />}
            {!!tab.pillLabel && <Pill label={tab.pillLabel} size="xs" clickable={false} />}
            {tab.closable && <CloseButton onClose={onClose} />}
        </TabViewWrapper>
    );

    return (
        <Tooltip title={tab.tooltip}>
            {/* Must nest inside the tooltip: a contextMenu dropdown wrapping it would swallow its hover handlers. */}
            {isMenuOpen ? (
                <ContextMenuWrapper onClick={onMenuClick}>
                    <Menu items={tab.contextMenuItems} trigger={['contextMenu']} open onOpenChange={setIsMenuOpen}>
                        {content}
                    </Menu>
                </ContextMenuWrapper>
            ) : (
                content
            )}
        </Tooltip>
    );
}

export interface Tab {
    name: string;
    key: string;
    component: JSX.Element;
    /** Shown in a pill after the name; a string for a composite count such as "18 · 325 nested". */
    count?: number | string;
    /** Short status label shown as a pill after the name, e.g. "BETA". */
    pillLabel?: string;
    onSelectTab?: () => void;
    tooltip?: string;
    id?: string;
    dataTestId?: string;
    disabled?: boolean;
    closable?: boolean;
    contextMenuItems?: ItemType[];
    /** Included in the tab error boundary reset keys so a new value clears a stuck fallback. */
    errorResetKey?: string;
}

export type TabErrorBoundaryProps = {
    resetKeys: string[];
    children: ReactNode;
};

export interface Props extends Pick<TabsProps, 'tabBarExtraContent'> {
    tabs: Tab[];
    selectedTab?: string;
    onChange?: (selectedTabKey: string) => void;
    onTabClick?: (activeKey: string, e: React.KeyboardEvent | React.MouseEvent) => void;
    urlMap?: Record<string, string>;
    onUrlChange?: (url: string) => void;
    defaultTab?: string;
    getCurrentUrl?: () => string;
    secondary?: boolean;
    styleOptions?: {
        containerHeight?: 'full' | 'auto';
        navMarginBottom?: number;
        navMarginTop?: number;
        navMarginLeft?: number;
        navMarginRight?: number;
        tabBorderRadius?: string;
        tabWidth?: string;
        tabMaxWidth?: string;
        tabMinWidth?: string;
    };
    addPaddingLeft?: boolean;
    hideTabsHeader?: boolean;
    scrollToTopOnChange?: boolean;
    maxHeight?: string;
    stickyHeader?: boolean;
    destroyInactiveTabPane?: boolean;
    hideNavOperations?: boolean;
    onTabClose?: (tabKey: string) => void;
    /** Wraps each tab's content, e.g. to contain a crashing tab. Without it the error propagates past Tabs. */
    tabErrorBoundary?: ComponentType<TabErrorBoundaryProps>;
}

/**
 * Outside alchemy-components, import Tabs from '@app/sharedV2/tabs/Tabs' instead: it passes the app
 * error boundary, so a crashing tab shows an error state instead of taking the page down.
 */
export function Tabs({
    tabs,
    selectedTab,
    onChange,
    onTabClick,
    urlMap,
    onUrlChange = (url) => window.history.replaceState({}, '', url),
    defaultTab,
    getCurrentUrl = () => removeRuntimePath(window.location.pathname),
    secondary,
    styleOptions,
    addPaddingLeft,
    hideTabsHeader,
    scrollToTopOnChange = false,
    maxHeight = '100%',
    stickyHeader = false,
    destroyInactiveTabPane,
    tabBarExtraContent,
    hideNavOperations,
    onTabClose,
    tabErrorBoundary: TabErrorBoundary,
}: Props) {
    const tabsContainerRef = useRef<HTMLDivElement>(null);

    // Scroll to top when selectedTab changes if scrollToTopOnChange is enabled
    useEffect(() => {
        if (scrollToTopOnChange && tabsContainerRef.current) {
            tabsContainerRef.current.scrollTo({ top: 0, behavior: 'smooth' });
        }
    }, [selectedTab, scrollToTopOnChange]);

    // Create reverse mapping from URLs to tab keys if urlMap is provided
    const urlToTabMap = React.useMemo(() => {
        if (!urlMap) return {};
        const map: Record<string, string> = {};
        Object.entries(urlMap).forEach(([tabKey, url]) => {
            map[url] = tabKey;
        });
        return map;
    }, [urlMap]);

    // Handle initial tab selection based on URL if urlMap is provided
    useEffect(() => {
        if (!urlMap || !onChange) return;

        const currentUrl = getCurrentUrl();
        const tabFromUrl = urlToTabMap[currentUrl];

        if (tabFromUrl && tabFromUrl !== selectedTab) {
            onChange(tabFromUrl);
        } else if (!tabFromUrl && defaultTab && defaultTab !== selectedTab) {
            onChange(defaultTab);
            onUrlChange(urlMap[defaultTab]);
        }
    }, [getCurrentUrl, onChange, onUrlChange, selectedTab, urlMap, urlToTabMap, defaultTab]);

    const StyledTabs = secondary ? StyledTabsSecondary : StyledTabsPrimary;

    const items = tabs.map((tab) => ({
        key: tab.key,
        label: (
            <TabView
                tab={tab}
                onClose={() => onTabClose?.(tab.key)}
                width={styleOptions?.tabWidth}
                maxWidth={styleOptions?.tabMaxWidth}
                minTabWidth={styleOptions?.tabMinWidth}
            />
        ),
        disabled: tab.disabled,
        children: TabErrorBoundary ? (
            <TabErrorBoundary resetKeys={[tab.key, tab.errorResetKey ?? '']}>{tab.component}</TabErrorBoundary>
        ) : (
            tab.component
        ),
    }));
    const tabsContent = (
        <StyledTabs
            activeKey={selectedTab}
            items={items}
            onChange={(key) => {
                if (onChange) onChange(key);
                if (urlMap && onUrlChange && urlMap[key]) {
                    onUrlChange(urlMap[key]);
                }
            }}
            onTabClick={onTabClick}
            destroyInactiveTabPane={destroyInactiveTabPane}
            $navMarginBottom={styleOptions?.navMarginBottom}
            $navMarginTop={styleOptions?.navMarginTop}
            $navMarginLeft={styleOptions?.navMarginLeft}
            $navMarginRight={styleOptions?.navMarginRight}
            $containerHeight={styleOptions?.containerHeight}
            $tabBorderRadius={styleOptions?.tabBorderRadius}
            $addPaddingLeft={addPaddingLeft}
            $hideTabsHeader={!!hideTabsHeader}
            $scrollable={scrollToTopOnChange}
            $stickyHeader={stickyHeader}
            $hideNavOperations={hideNavOperations}
            tabBarExtraContent={tabBarExtraContent}
        />
    );

    if (scrollToTopOnChange) {
        return (
            <ScrollableTabsContainer ref={tabsContainerRef} $maxHeight={maxHeight}>
                {tabsContent}
            </ScrollableTabsContainer>
        );
    }

    return tabsContent;
}
