import { Button, Icon, Text } from '@components';
import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { CaretRight } from '@phosphor-icons/react/dist/csr/CaretRight';
import { Plus } from '@phosphor-icons/react/dist/csr/Plus';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import AddRelatedTermsModal from '@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal';
import RelationshipTypePill from '@app/entityV2/glossaryTerm/profile/RelationshipTypePill';
import {
    RelatedTermItem,
    TermRelationshipGroup,
    getDirectionLabel,
    getGroupLabel,
    getItemId,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useRemoveTermRelationship from '@app/entityV2/glossaryTerm/profile/useRemoveTermRelationship';
import useTermRelationshipPrivileges from '@app/entityV2/glossaryTerm/profile/useTermRelationshipPrivileges';
import useTermRelationships from '@app/entityV2/glossaryTerm/profile/useTermRelationships';
import { useEntityData, useRouteToTab } from '@app/entityV2/shared/EntityContext';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import SectionActionButton from '@app/entityV2/shared/containers/profile/sidebar/SectionActionButton';
import { SidebarSection } from '@app/entityV2/shared/containers/profile/sidebar/SidebarSection';
import GlossaryTermPill from '@app/glossaryV2/GlossaryTermPill';
import { getGlossaryTermColor, useGenerateGlossaryColorFromPalette } from '@app/glossaryV2/colorUtils';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { EntityType, GlossaryTerm } from '@types';

// The sidebar previews a term's relationships; the Related Terms tab lists the rest.
const MAX_TERMS_PER_GROUP = 10;

const Groups = styled.div`
    display: flex;
    flex-direction: column;
    gap: 4px;
`;

const GroupToggle = styled.button`
    display: flex;
    align-items: center;
    gap: 4px;
    max-width: 100%;
    padding: 2px 0;
    border: none;
    background: none;
    cursor: pointer;
    color: ${(props) => props.theme.colors.icon};
`;

const GroupContent = styled.div`
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 4px;
    padding: 4px 0 8px;
`;

const DirectionLabel = styled.div`
    font-size: 12px;
    color: ${(props) => props.theme.colors.textTertiary};
`;

const Terms = styled.div`
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
`;

const TermLink = styled(Link)`
    display: inline-flex;
    max-width: 100%;
    min-width: 0;
`;

type TermPillProps = {
    item: RelatedTermItem;
    onRemove?: (displayName: string) => void;
};

function RelatedTermPill({ item, onRemove }: TermPillProps) {
    const entityRegistry = useEntityRegistry();
    const generateColor = useGenerateGlossaryColorFromPalette();
    const displayName = entityRegistry.getDisplayName(EntityType.GlossaryTerm, item.entity);
    return (
        <TermLink to={entityRegistry.getEntityUrl(EntityType.GlossaryTerm, item.urn)}>
            <GlossaryTermPill
                name={displayName}
                color={getGlossaryTermColor(item.entity as GlossaryTerm, generateColor)}
                clickable
                dataTestId={`sidebar-related-term-${displayName}`}
                onRemove={
                    onRemove
                        ? (e) => {
                              e.preventDefault();
                              e.stopPropagation();
                              onRemove(displayName);
                          }
                        : undefined
                }
            />
        </TermLink>
    );
}

type GroupProps = {
    group: TermRelationshipGroup;
    items: RelatedTermItem[];
    onRemove?: (item: RelatedTermItem, displayName: string) => void;
};

function RelationshipGroup({ group, items, onRemove }: GroupProps) {
    const { t } = useTranslation('entity.types');
    const routeToTab = useRouteToTab();
    const [expanded, setExpanded] = useState(false);
    const label = getGroupLabel(group.key);
    const shown = items.slice(0, MAX_TERMS_PER_GROUP);
    // A group that reads differently from the other term lists each direction under its own name.
    const hasTwoNames = getDirectionLabel(group.key, false) !== getDirectionLabel(group.key, true);
    const runs = hasTwoNames
        ? [false, true].map((isIncoming) => ({
              label: getDirectionLabel(group.key, isIncoming),
              terms: shown.filter((item) => item.isIncoming === isIncoming),
          }))
        : [{ label: undefined, terms: shown }];

    return (
        <div>
            <GroupToggle
                type="button"
                aria-expanded={expanded}
                onClick={() => setExpanded((prev) => !prev)}
                data-testid={`sidebar-relationship-group-${group.key}`}
            >
                <RelationshipTypePill label={label} groupKey={group.key} count={group.count} size="sm" />
                <Icon icon={expanded ? CaretDown : CaretRight} size="sm" />
            </GroupToggle>
            {expanded && (
                <GroupContent>
                    {runs
                        .filter((run) => run.terms.length)
                        .map((run) => (
                            <React.Fragment key={run.label ?? group.key}>
                                {run.label && <DirectionLabel>{run.label}</DirectionLabel>}
                                <Terms>
                                    {run.terms.map((item) => (
                                        <RelatedTermPill
                                            key={getItemId(item)}
                                            item={item}
                                            onRemove={onRemove && ((displayName) => onRemove(item, displayName))}
                                        />
                                    ))}
                                </Terms>
                            </React.Fragment>
                        ))}
                    {group.count > shown.length && (
                        <Button
                            variant="link"
                            size="sm"
                            onClick={() =>
                                routeToTab({ tabName: EntityTabPath.RELATED_TERMS, tabParams: { filter: group.key } })
                            }
                        >
                            {t('glossaryTerm.viewAllInRelationship', { count: group.count })}
                        </Button>
                    )}
                </GroupContent>
            )}
        </div>
    );
}

export default function SidebarRelatedTermsSection() {
    const { t } = useTranslation('entity.types');
    const { urn } = useEntityData();
    const [showAddModal, setShowAddModal] = useState(false);
    const { groups, items, total, failed } = useTermRelationships(urn);
    const { requestRemove, removeConfirmationModal } = useRemoveTermRelationship();
    const { canEdit } = useTermRelationshipPrivileges();

    if (!groups.length && !failed) return null;

    const content = failed ? (
        <Text size="sm" color="gray" data-testid="sidebar-related-terms-error">
            {t('glossaryTerm.relatedTermsLoadError')}
        </Text>
    ) : (
        <Groups>
            {groups.map((group) => (
                <RelationshipGroup
                    key={group.key}
                    group={group}
                    items={items.filter((item) => item.groupKey === group.key)}
                    onRemove={canEdit ? (item, displayName) => requestRemove({ item, displayName }) : undefined}
                />
            ))}
        </Groups>
    );

    return (
        <>
            <SidebarSection
                title={t('glossaryTerm.relatedTermsTab')}
                count={total}
                content={content}
                extra={
                    canEdit && (
                        <SectionActionButton
                            icon={Plus}
                            onClick={(e: React.MouseEvent) => {
                                e.stopPropagation();
                                setShowAddModal(true);
                            }}
                            dataTestId="sidebar-add-related-terms"
                        />
                    )
                }
            />
            {showAddModal && <AddRelatedTermsModal onClose={() => setShowAddModal(false)} />}
            {removeConfirmationModal}
        </>
    );
}
