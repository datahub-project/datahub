import queryString from 'query-string';
import React, { useCallback, useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useInView } from 'react-intersection-observer';
import { useLocation } from 'react-router-dom';
import styled from 'styled-components/macro';

import AddRelatedTermsModal from '@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal';
import RelatedTerm from '@app/entityV2/glossaryTerm/profile/RelatedTerm';
import {
    getDirectionLabel,
    getGroupLabel,
    getGroupPill,
} from '@app/entityV2/glossaryTerm/profile/relationshipGroupDisplay';
import { getItemId, sumCounts } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useRemoveTermRelationship from '@app/entityV2/glossaryTerm/profile/useRemoveTermRelationship';
import useTermRelationshipGroups from '@app/entityV2/glossaryTerm/profile/useTermRelationshipGroups';
import useTermRelationshipList from '@app/entityV2/glossaryTerm/profile/useTermRelationshipList';
import useTermRelationshipPrivileges, {
    canEditGroup,
} from '@app/entityV2/glossaryTerm/profile/useTermRelationshipPrivileges';
import { useEntityData, useRouteToTab } from '@app/entityV2/shared/EntityContext';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import RelationshipTypePill from '@app/ontologyGraph/RelationshipTypePill';
import { Button, Text } from '@src/alchemy-components';
import EmptySimpleImage from '@src/images/empty-simple.svg?react';

const Wrapper = styled.div`
    display: flex;
    flex-direction: column;
    width: 100%;
    padding: 16px;
    gap: 16px;
`;

const FilterRow = styled.div`
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    align-items: center;
`;

// Only the selected pill is at full strength.
const FilterToggle = styled.span<{ $faded: boolean }>`
    display: inline-flex;
    opacity: ${(props) => (props.$faded ? 0.45 : 1)};
    transition: opacity 0.15s;

    &:hover {
        opacity: 1;
    }
`;

const ContentArea = styled.div`
    display: flex;
    flex-direction: column;
    gap: 12px;
`;

const LoadMoreError = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
`;

const EmptyStateContainer = styled.div`
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    padding: 48px 0;
    gap: 12px;

    svg {
        width: 120px;
        height: 120px;
    }
`;

export default function GlossaryRelatedTerms() {
    const { t } = useTranslation('entity.types');
    const { t: tc } = useTranslation('common.actions');
    const { urn } = useEntityData();
    const routeToTab = useRouteToTab();
    const location = useLocation();
    const selectedFilter = [queryString.parse(location.search).filter].flat()[0] || undefined;
    const [showAddModal, setShowAddModal] = useState(false);
    const { groups: allGroups, loaded, failed: groupsFailed } = useTermRelationshipGroups(urn);
    const hasRelationships = allGroups.length > 0;
    const { requestRemove, removeConfirmationModal } = useRemoveTermRelationship();
    const privileges = useTermRelationshipPrivileges();

    const setSelectedFilter = useCallback(
        (filter: string | undefined) => {
            routeToTab({
                tabName: EntityTabPath.RELATED_TERMS,
                tabParams: filter ? { filter } : undefined,
                method: 'replace',
            });
        },
        [routeToTab],
    );

    const selectedGroup = allGroups.find((group) => group.key === selectedFilter);
    // Once loaded, drop a selected filter this term has no relationships for.
    const isStaleFilter = loaded && !!selectedFilter && !selectedGroup;
    useEffect(() => {
        if (isStaleFilter) setSelectedFilter(undefined);
    }, [isStaleFilter, setSelectedFilter]);

    const {
        items,
        groups,
        loading,
        failed: listFailed,
        loadingMore,
        loadMoreFailed,
        hasMore,
        loadMore,
    } = useTermRelationshipList(urn, { allGroups, group: selectedGroup });
    const groupByKey = new Map(groups.map((group) => [group.key, group]));

    // The marker after the last card is only there while another page can be asked for, and asks
    // for it each time it comes into view.
    const [scrollEndRef] = useInView({
        onChange: (isAtScrollEnd) => {
            if (isAtScrollEnd) loadMore();
        },
    });

    const failed = groupsFailed || listFailed;

    // Adding opens on the selected relationship, so the viewer must be able to add that one.
    const canAdd = selectedGroup ? canEditGroup(privileges, selectedGroup) : privileges.canAdd;

    return (
        <Wrapper data-testid="related-terms-tab" aria-busy={!failed && (!loaded || loading)}>
            {hasRelationships && (
                <FilterRow>
                    <FilterToggle $faded={!!selectedGroup}>
                        <RelationshipTypePill
                            label={t('glossaryTerm.allRelationshipsFilter')}
                            count={sumCounts(groups)}
                            size="sm"
                            selected={!selectedGroup}
                            onClick={() => setSelectedFilter(undefined)}
                            dataTestId="related-terms-filter-all"
                        />
                    </FilterToggle>
                    {groups.map((group) => (
                        <FilterToggle key={group.key} $faded={selectedGroup?.key !== group.key}>
                            <RelationshipTypePill
                                label={getGroupLabel(group)}
                                count={group.count}
                                size="sm"
                                {...getGroupPill(group)}
                                selected={selectedGroup?.key === group.key}
                                onClick={() =>
                                    setSelectedFilter(selectedGroup?.key === group.key ? undefined : group.key)
                                }
                                dataTestId={`related-terms-filter-${getGroupLabel(group)}`}
                            />
                        </FilterToggle>
                    ))}
                </FilterRow>
            )}

            {canAdd && (
                <div>
                    <Button variant="filled" color="primary" size="sm" onClick={() => setShowAddModal(true)}>
                        {t('glossaryTerm.addTermsButton')}
                    </Button>
                </div>
            )}

            {loaded && !hasRelationships && (
                <EmptyStateContainer>
                    <EmptySimpleImage />
                    <Text size="md" color="gray" weight="bold">
                        {t('glossaryTerm.noRelatedTermsYet')}
                    </Text>
                </EmptyStateContainer>
            )}
            {failed && (
                <Text size="md" color="gray" data-testid="related-terms-error">
                    {t('glossaryTerm.relatedTermsLoadError')}
                </Text>
            )}

            {items.length > 0 && (
                <ContentArea>
                    {items.flatMap((item) => {
                        const group = groupByKey.get(item.groupKey);
                        if (!group) return [];
                        return [
                            <RelatedTerm
                                key={getItemId(item)}
                                item={item}
                                typeBadge={getDirectionLabel(group, item.isIncoming)}
                                typePill={getGroupPill(group)}
                                onRemove={
                                    canEditGroup(privileges, group)
                                        ? (displayName) => requestRemove({ group, item, displayName })
                                        : undefined
                                }
                            />,
                        ];
                    })}
                    {hasMore && !loadingMore && !loadMoreFailed && <div ref={scrollEndRef} />}
                    {loadMoreFailed && (
                        <LoadMoreError data-testid="related-terms-load-more-error">
                            <Text size="md" color="gray">
                                {t('glossaryTerm.relatedTermsLoadMoreError')}
                            </Text>
                            <Button variant="text" size="sm" onClick={loadMore}>
                                {tc('retry')}
                            </Button>
                        </LoadMoreError>
                    )}
                </ContentArea>
            )}

            {showAddModal && (
                <AddRelatedTermsModal onClose={() => setShowAddModal(false)} relationshipKey={selectedGroup?.key} />
            )}
            {removeConfirmationModal}
        </Wrapper>
    );
}
