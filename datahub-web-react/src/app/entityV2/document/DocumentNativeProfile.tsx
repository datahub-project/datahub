import { Loader } from '@components';
import { ListBullets } from '@phosphor-icons/react/dist/csr/ListBullets';
import React, { useContext, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { getDocumentOverrideProperties } from '@app/entityV2/document/document.utils';
import { DocumentSummaryTab } from '@app/entityV2/document/summary/DocumentSummaryTab';
import EntityContext from '@app/entityV2/shared/EntityContext';
import { EntitySidebarTabKey } from '@app/entityV2/shared/constants';
import { getDataForEntityType } from '@app/entityV2/shared/containers/profile/entityData';
import DataProductSection from '@app/entityV2/shared/containers/profile/sidebar/DataProduct/DataProductSection';
import { SidebarDomainSection } from '@app/entityV2/shared/containers/profile/sidebar/Domain/SidebarDomainSection';
import EntityProfileSidebar from '@app/entityV2/shared/containers/profile/sidebar/EntityProfileSidebar';
import { SidebarOwnerSection } from '@app/entityV2/shared/containers/profile/sidebar/Ownership/sidebar/SidebarOwnerSection';
import { SidebarRelatedAssetsSection } from '@app/entityV2/shared/containers/profile/sidebar/RelatedAssets/SidebarRelatedAssetsSection';
import { SidebarGlossaryTermsSection } from '@app/entityV2/shared/containers/profile/sidebar/SidebarGlossaryTermsSection';
import { SidebarTagsSection } from '@app/entityV2/shared/containers/profile/sidebar/SidebarTagsSection';
import { useFinalSidebarTabs } from '@app/entityV2/shared/containers/profile/utils';
import { PropertiesTab } from '@app/entityV2/shared/tabs/Properties/PropertiesTab';
import { TabContextType } from '@app/entityV2/shared/types';
import { PageTemplateProvider } from '@app/homeV3/context/PageTemplateContext';
import CompactContext from '@app/sharedV2/CompactContext';
import { EntityHead } from '@app/sharedV2/EntityHead';
import EntitySidebarContext, { entitySidebarContextDefaults } from '@app/sharedV2/EntitySidebarContext';
import { DiscardUnsavedChangesConfirmationProvider } from '@app/sharedV2/confirmation/DiscardUnsavedChangesConfirmationContext';
import useEntitySidebarWidth from '@app/sharedV2/sidebar/useEntitySidebarWidth';

import { EntityType, PageTemplateSurfaceType } from '@types';

const Container = styled.div`
    display: flex;
    height: 100%;
    width: 100%;
    overflow: hidden;
`;

const ContentArea = styled.div`
    flex-grow: 1;
    display: flex;
    flex-direction: column;
    height: 100%;
    max-height: 100%;
    overflow: hidden;
    min-height: 0;
    min-width: 0;
`;

const ContentWrapper = styled.div`
    height: 100%;
    overflow: hidden;
    display: flex;
    flex-direction: column;
    flex: 1;
`;

const ContentCard = styled.div`
    padding-top: 12px;
    background-color: ${(props) => props.theme.colors.bg};
    border-radius: 12px;
    display: flex;
    flex-direction: column;
    flex: 1;
    /* shadowSm matches what other entity-profile cards use (glossary, domain).
       shadowMd has a 24px blur that gets clipped by the shell's 8px inset,
       producing visible "shadow stripes" on the top/right edges of the document card. */
    box-shadow: ${(props) => props.theme.colors.shadowSm};
    height: 100%;
    overflow: hidden;
`;

const MainContent = styled.div`
    flex: 1;
    overflow-y: auto;
    /* Always reserve space for the scrollbar so content doesn't shift when it appears/disappears
       (e.g. when expanding a section makes the page taller). */
    scrollbar-gutter: stable;
    padding: 0 20px 20px 20px;
`;

const LoadingWrapper = styled.div`
    display: flex;
    align-items: center;
    justify-content: center;
    height: 40px;
    width: 100%;
`;

interface Props {
    urn: string;
    document: any; // Using any to avoid GraphQL type mismatches
    loading?: boolean;
    refetch: () => Promise<any>;
}

// Define sidebar sections - these will be wrapped in a Summary tab
// For context documents, we only show Owners to keep the sidebar simple
const sidebarSections = [
    {
        component: SidebarOwnerSection,
    },
    {
        component: SidebarTagsSection,
        display: {
            visible: () => true,
        },
    },
    {
        component: SidebarGlossaryTermsSection,
        display: {
            visible: () => true,
        },
    },
    {
        component: SidebarDomainSection,
        display: {
            visible: () => true,
        },
    },
    {
        component: DataProductSection,
        display: {
            visible: () => true,
        },
    },
    {
        component: SidebarRelatedAssetsSection,
        display: {
            visible: () => true,
        },
    },
];

/**
 * Profile for native documents (documents created directly in DataHub)
 * Uses a custom single-page editor with editable title and content
 */
export const DocumentNativeProfile: React.FC<Props> = ({ urn, document, loading = false, refetch }) => {
    const { t } = useTranslation('entity.types');
    const [sidebarClosed, setSidebarClosed] = useState(true); // Start closed by default
    const isCompact = useContext(CompactContext);
    // Compact mode renders inside a host (search, lineage, ...) that owns the sidebar width.
    const { width: hostSidebarWidth } = useContext(EntitySidebarContext);
    const { width: sidebarWidth, setWidth: setSidebarWidth } = useEntitySidebarWidth();

    const sidebarTabs = [
        {
            key: EntitySidebarTabKey.PROPERTIES,
            name: t('tab.properties'),
            component: PropertiesTab,
            icon: ListBullets,
            display: {
                visible: () => true,
                enabled: () => true,
            },
        },
    ];

    const sidebarContextType = isCompact ? TabContextType.SEARCH_SIDEBAR : TabContextType.PROFILE_SIDEBAR;
    const finalSidebarTabs = useFinalSidebarTabs(sidebarTabs, sidebarSections, sidebarContextType);

    // Same shaping as the EXTERNAL profile: lifts info.customProperties to the root so the Properties tab finds them.
    const entityData = useMemo(
        () => getDataForEntityType({ data: document, getOverrideProperties: getDocumentOverrideProperties }),
        [document],
    );

    if (!document) {
        return null;
    }

    // Wrap refetch for EntityContext
    const wrappedRefetch = async () => {
        return refetch();
    };

    // If in compact mode (e.g., search results sidebar), just render the sidebar
    if (isCompact) {
        return (
            <EntityContext.Provider
                value={{
                    urn,
                    entityType: EntityType.Document,
                    entityData,
                    loading,
                    baseEntity: document,
                    dataNotCombinedWithSiblings: undefined,
                    routeToTab: () => {},
                    refetch: wrappedRefetch,
                    lineage: undefined,
                }}
            >
                <EntityProfileSidebar
                    tabs={finalSidebarTabs}
                    type="card"
                    focused
                    contextType={sidebarContextType}
                    width={hostSidebarWidth}
                />
            </EntityContext.Provider>
        );
    }

    // Full profile view
    return (
        <EntityContext.Provider
            value={{
                urn,
                entityType: EntityType.Document,
                entityData,
                loading,
                baseEntity: document,
                dataNotCombinedWithSiblings: undefined,
                routeToTab: () => {},
                refetch: wrappedRefetch,
                lineage: undefined,
            }}
        >
            <PageTemplateProvider templateType={PageTemplateSurfaceType.AssetSummary}>
                <EntitySidebarContext.Provider
                    value={{
                        ...entitySidebarContextDefaults,
                        isClosed: sidebarClosed,
                        setSidebarClosed,
                        width: sidebarWidth,
                        setWidth: setSidebarWidth,
                    }}
                >
                    <EntityHead />
                    <Container>
                        <ContentArea>
                            <ContentWrapper>
                                <ContentCard>
                                    {loading ? (
                                        <LoadingWrapper>
                                            <Loader size="sm" />
                                        </LoadingWrapper>
                                    ) : (
                                        <MainContent>
                                            {/* Prompts before navigating away with unsaved explicit-save body edits */}
                                            <DiscardUnsavedChangesConfirmationProvider>
                                                <DocumentSummaryTab />
                                            </DiscardUnsavedChangesConfirmationProvider>
                                        </MainContent>
                                    )}
                                </ContentCard>
                            </ContentWrapper>
                        </ContentArea>
                        <EntityProfileSidebar tabs={finalSidebarTabs} type="card" width={sidebarWidth} />
                    </Container>
                </EntitySidebarContext.Provider>
            </PageTemplateProvider>
        </EntityContext.Provider>
    );
};
