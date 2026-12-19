import { Button, Tooltip } from '@components';
import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import { Clock } from '@phosphor-icons/react/dist/csr/Clock';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory } from 'react-router-dom';
import styled from 'styled-components';

import { useModalContext } from '@components/components/Modal/ModalContext';

import { DocumentTreeNode } from '@app/document/DocumentTreeContext';
import { useDocumentPermissions } from '@app/document/hooks/useDocumentPermissions';
import { DocumentChangeHistoryDrawer } from '@app/entityV2/document/changeHistory/DocumentChangeHistoryDrawer';
import LazyOkfFrontmatterCard from '@app/entityV2/document/okf/LazyOkfFrontmatterCard';
import { EditableContent } from '@app/entityV2/document/summary/EditableContent';
import { EditableTitle } from '@app/entityV2/document/summary/EditableTitle';
import { ImportedDocumentBanner } from '@app/entityV2/document/summary/ImportedDocumentBanner';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import PropertiesHeader from '@app/entityV2/summary/properties/PropertiesHeader';
import { DocumentActionsMenu } from '@app/homeV2/layout/sidebar/documents/DocumentActionsMenu';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Document, EntityType } from '@types';

const SummaryWrapper = styled.div`
    padding: 40px 10%;
    display: flex;
    flex-direction: column;
    gap: 16px;
`;

const HeaderRow = styled.div`
    display: flex;
    align-items: flex-start;
    gap: 16px;
    width: 100%;
`;

const TitleSection = styled.div`
    flex: 1;
    min-width: 0; /* Critical: allow flex item to shrink below its content size */
`;

const TopRightButtonsContainer = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
    flex-shrink: 0; /* Buttons take precedence - don't shrink */
`;

const TopRightButton = styled(Button)`
    background: transparent;
    border: none;
    cursor: pointer;
    padding: 8px;
    border-radius: 6px;
    display: flex;
    align-items: center;
    justify-content: center;
    color: ${(props) => props.theme.colors.icon};

    &:hover {
        background-color: ${(props) => props.theme.colors.bgSurface};
    }
`;

const ActionsMenuWrapper = styled.div`
    display: flex;
    align-items: center;

    /* Style the menu button to match other top right buttons */
    button {
        background: transparent;
        border: none;
        cursor: pointer;
        padding: 8px;
        border-radius: 6px;
        display: flex;
        align-items: center;
        justify-content: center;
        color: ${(props) => props.theme.colors.icon};
        min-width: auto;
        width: auto;
        height: auto;

        &:hover {
            background-color: ${(props) => props.theme.colors.bgSurface};
        }
    }
`;

const Breadcrumb = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
    font-size: 14px;
    color: ${(props) => props.theme.colors.textSecondary};
    margin-bottom: 0px;
`;

const BreadcrumbLink = styled.a`
    color: ${(props) => props.theme.colors.textSecondary};
    text-decoration: none;
    cursor: pointer;

    &:hover {
        text-decoration: underline;
    }
`;

const BreadcrumbSeparator = styled.span`
    color: ${(props) => props.theme.colors.textSecondary};
    margin: 0 4px;
`;

interface DocumentSummaryTabProps {
    onDelete?: (deletedNode: DocumentTreeNode | null) => void;
    onMove?: (documentUrn: string) => void;
}

export const DocumentSummaryTab: React.FC<DocumentSummaryTabProps> = ({ onDelete, onMove }) => {
    const { t } = useTranslation('entity.types');
    const { urn, entityData } = useEntityData();
    const document = entityData as Document;
    const history = useHistory();
    const entityRegistry = useEntityRegistry();
    const { isInsideModal } = useModalContext();
    const [isHistoryDrawerOpen, setIsHistoryDrawerOpen] = useState(false);
    const { canDelete, canMove } = useDocumentPermissions(urn);

    const documentContent = document?.info?.contents?.text || '';

    // Get parent documents hierarchy (ordered: direct parent, parent's parent, ...)
    const parentDocuments = document?.parentDocuments?.documents || [];
    // Get the direct parent URN (first in the array)
    const currentParentUrn = parentDocuments.length > 0 ? parentDocuments[0].urn : null;

    const handleParentClick = (parentUrn: string) => {
        history.push(entityRegistry.getEntityUrl(EntityType.Document, parentUrn));
    };

    const handleGoToDocument = () => {
        const url = entityRegistry.getEntityUrl(EntityType.Document, urn);
        history.push(url);
    };

    return (
        <>
            <SummaryWrapper key={urn}>
                {/* Imported documents are read-only here: name the source and link to it */}
                <ImportedDocumentBanner document={document} />

                {/* Header row with title and buttons - uses flexbox for natural wrapping */}
                <HeaderRow>
                    <TitleSection>
                        {/* Parent documents breadcrumb - show full hierarchy */}
                        {parentDocuments.length > 0 && (
                            <Breadcrumb>
                                {[...parentDocuments].reverse().map((parent, index) => (
                                    <React.Fragment key={parent.urn}>
                                        <BreadcrumbLink
                                            data-testid="parent-breadcrumb-link"
                                            onClick={() => handleParentClick(parent.urn)}
                                        >
                                            {parent.info?.title || t('document.untitledFallback')}
                                        </BreadcrumbLink>
                                        {index < parentDocuments.length - 1 && (
                                            // eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) decorative breadcrumb separator
                                            <BreadcrumbSeparator>/</BreadcrumbSeparator>
                                        )}
                                    </React.Fragment>
                                ))}
                            </Breadcrumb>
                        )}

                        {/* Simple Notion-style title input - click to edit */}
                        <EditableTitle documentUrn={urn} initialTitle={document?.info?.title || ''} />
                    </TitleSection>

                    {/* Top right buttons - History and Expand (when in modal) */}
                    <TopRightButtonsContainer>
                        <Tooltip title={t('document.viewChangeHistory')}>
                            <TopRightButton
                                variant="text"
                                onClick={() => setIsHistoryDrawerOpen(true)}
                                aria-label={t('document.viewChangeHistory')}
                                icon={{ icon: Clock, size: '2xl' }}
                            />
                        </Tooltip>
                        {isInsideModal && (
                            <Tooltip title={t('document.goToDocumentProfile')}>
                                <TopRightButton
                                    variant="text"
                                    onClick={handleGoToDocument}
                                    data-testid="expand-go-to-document-button"
                                    icon={{ icon: ArrowSquareOut, size: '2xl' }}
                                />
                            </Tooltip>
                        )}
                        <ActionsMenuWrapper>
                            <DocumentActionsMenu
                                documentUrn={urn}
                                currentParentUrn={currentParentUrn}
                                canDelete={canDelete}
                                canMove={canMove}
                                onDelete={onDelete}
                                shouldNavigateOnDelete={!isInsideModal}
                                onMove={onMove}
                            />
                        </ActionsMenuWrapper>
                    </TopRightButtonsContainer>
                </HeaderRow>

                {/* Properties list - reuses SummaryTab component */}
                <PropertiesHeader />

                <LazyOkfFrontmatterCard key={`okf-${urn}`} okfProperties={document?.okfProperties} />

                {/* Document Contents */}
                <EditableContent
                    documentUrn={urn}
                    initialContent={documentContent}
                    relatedAssets={document?.info?.relatedAssets || undefined}
                    relatedDocuments={document?.info?.relatedDocuments || undefined}
                />
            </SummaryWrapper>

            {/* Change History Drawer */}
            <DocumentChangeHistoryDrawer
                urn={urn}
                open={isHistoryDrawerOpen}
                onClose={() => setIsHistoryDrawerOpen(false)}
            />
        </>
    );
};
