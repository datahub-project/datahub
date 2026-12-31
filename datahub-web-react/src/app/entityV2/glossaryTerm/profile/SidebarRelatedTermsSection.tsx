import { Button, Icon, Text } from '@components';
import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { CaretRight } from '@phosphor-icons/react/dist/csr/CaretRight';
import { Plus } from '@phosphor-icons/react/dist/csr/Plus';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import AddRelatedTermsModal from '@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal';
import {
    getDirectionLabel,
    getGroupLabel,
    getGroupPill,
    hasTwoNames,
} from '@app/entityV2/glossaryTerm/profile/relationshipGroupDisplay';
import {
    RelatedTermItem,
    TermRelationshipGroup,
    getItemId,
} from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useRemoveTermRelationship from '@app/entityV2/glossaryTerm/profile/useRemoveTermRelationship';
import useTermRelationshipGroups from '@app/entityV2/glossaryTerm/profile/useTermRelationshipGroups';
import useTermRelationshipList from '@app/entityV2/glossaryTerm/profile/useTermRelationshipList';
import useTermRelationshipPrivileges, {
    TermRelationshipPrivileges,
    canEditGroup,
} from '@app/entityV2/glossaryTerm/profile/useTermRelationshipPrivileges';
import { useEntityData, useRouteToTab } from '@app/entityV2/shared/EntityContext';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import SectionActionButton from '@app/entityV2/shared/containers/profile/sidebar/SectionActionButton';
import { SidebarSection } from '@app/entityV2/shared/containers/profile/sidebar/SidebarSection';
import GlossaryTermPill from '@app/glossaryV2/GlossaryTermPill';
import { getGlossaryTermColor, useGenerateGlossaryColorFromPalette } from '@app/glossaryV2/colorUtils';
import RelationshipTypePill from '@app/ontologyGraph/RelationshipTypePill';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { EntityType, GlossaryTerm } from '@types';

// The sidebar previews a term's relationships; the Related Terms tab lists the rest.
const MAX_GROUPS = 10;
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
    const type = item.entity?.type ?? EntityType.GlossaryTerm;
    const displayName = item.entity ? entityRegistry.getDisplayName(type, item.entity) : item.urn;
    return (
        <TermLink to={entityRegistry.getEntityUrl(type, item.urn)}>
            <GlossaryTermPill
                name={displayName}
                color={getGlossaryTermColor((item.entity ?? { urn: item.urn }) as GlossaryTerm, generateColor)}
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
    privileges: TermRelationshipPrivileges;
    onRemove: (item: RelatedTermItem, displayName: string) => void;
};

function RelationshipGroup({ group, privileges, onRemove }: GroupProps) {
    const { t } = useTranslation('entity.types');
    const { t: tc } = useTranslation('common.actions');
    const { urn } = useEntityData();
    const routeToTab = useRouteToTab();
    const [expanded, setExpanded] = useState(false);
    const label = getGroupLabel(group);
    // A group's terms come from the first page of relationships, which every view of them shares.
    const list = useTermRelationshipList(urn, { allGroups: [group], group });
    const items = list.items.slice(0, MAX_TERMS_PER_GROUP);
    // A group that reads differently from the other side lists each direction under its own name.
    const runs = hasTwoNames(group)
        ? [false, true].map((isIncoming) => ({
              label: getDirectionLabel(group, isIncoming),
              terms: items.filter((item) => item.isIncoming === isIncoming),
          }))
        : [{ label: undefined, terms: items }];
    return (
        <div>
            <GroupToggle
                type="button"
                aria-expanded={expanded}
                onClick={() => setExpanded((prev) => !prev)}
                data-testid={`sidebar-relationship-group-${label}`}
            >
                <RelationshipTypePill label={label} count={group.count} size="sm" {...getGroupPill(group)} />
                <Icon icon={expanded ? CaretDown : CaretRight} size="sm" />
            </GroupToggle>
            {expanded && (
                <GroupContent>
                    {list.failed && (
                        <Text size="sm" color="gray">
                            {t('glossaryTerm.relatedTermsLoadError')}
                        </Text>
                    )}
                    {runs
                        .filter((run) => run.terms.length)
                        .map((run) => (
                            <React.Fragment key={run.label ?? group.key}>
                                {run.label && (
                                    <DirectionLabel data-testid="sidebar-relationship-direction">
                                        {run.label}
                                    </DirectionLabel>
                                )}
                                <Terms>
                                    {run.terms.map((item) => (
                                        <RelatedTermPill
                                            key={getItemId(item)}
                                            item={item}
                                            onRemove={
                                                canEditGroup(privileges, group)
                                                    ? (displayName) => onRemove(item, displayName)
                                                    : undefined
                                            }
                                        />
                                    ))}
                                </Terms>
                            </React.Fragment>
                        ))}
                    {(list.hasMore || list.items.length > items.length) && (
                        <Button
                            variant="link"
                            size="sm"
                            onClick={() =>
                                routeToTab({ tabName: EntityTabPath.RELATED_TERMS, tabParams: { filter: group.key } })
                            }
                        >
                            {group.count === undefined
                                ? tc('viewAll')
                                : t('glossaryTerm.viewAllInRelationship', { count: group.count })}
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
    const routeToTab = useRouteToTab();
    const [showAddModal, setShowAddModal] = useState(false);
    const { groups, total, failed } = useTermRelationshipGroups(urn);
    const { requestRemove, removeConfirmationModal } = useRemoveTermRelationship();
    const privileges = useTermRelationshipPrivileges();

    if (!groups.length && !failed) return null;

    const content = failed ? (
        <Text size="sm" color="gray" data-testid="sidebar-related-terms-error">
            {t('glossaryTerm.relatedTermsLoadError')}
        </Text>
    ) : (
        <Groups>
            {groups.slice(0, MAX_GROUPS).map((group) => (
                <RelationshipGroup
                    key={group.key}
                    group={group}
                    privileges={privileges}
                    onRemove={(item, displayName) => requestRemove({ group, item, displayName })}
                />
            ))}
            {groups.length > MAX_GROUPS && (
                <div>
                    <Button
                        variant="link"
                        size="sm"
                        onClick={() => routeToTab({ tabName: EntityTabPath.RELATED_TERMS })}
                        data-testid="sidebar-more-relationship-groups"
                    >
                        {t('glossaryTerm.moreRelationshipTypes', { count: groups.length - MAX_GROUPS })}
                    </Button>
                </div>
            )}
        </Groups>
    );

    const addButton = privileges.canAdd ? (
        <SectionActionButton
            icon={Plus}
            onClick={(e) => {
                e.stopPropagation();
                setShowAddModal(true);
            }}
        />
    ) : undefined;

    return (
        <>
            <SidebarSection
                title={t('glossaryTerm.relatedTermsTab')}
                count={total}
                content={content}
                extra={addButton}
            />
            {showAddModal && <AddRelatedTermsModal onClose={() => setShowAddModal(false)} />}
            {removeConfirmationModal}
        </>
    );
}
