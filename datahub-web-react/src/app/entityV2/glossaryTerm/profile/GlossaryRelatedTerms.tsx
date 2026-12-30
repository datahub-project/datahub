import { Button, Loader, Text } from '@components';
import queryString from 'query-string';
import React, { useCallback, useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocation } from 'react-router-dom';
import styled from 'styled-components/macro';

import AddRelatedTermsModal from '@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal';
import RelatedTerm from '@app/entityV2/glossaryTerm/profile/RelatedTerm';
import RelationshipTypePill from '@app/entityV2/glossaryTerm/profile/RelationshipTypePill';
import { getGroupLabel, getItemId, getRelationship } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useRemoveTermRelationship from '@app/entityV2/glossaryTerm/profile/useRemoveTermRelationship';
import useTermRelationshipPrivileges from '@app/entityV2/glossaryTerm/profile/useTermRelationshipPrivileges';
import useTermRelationships from '@app/entityV2/glossaryTerm/profile/useTermRelationships';
import { useEntityData, useRouteToTab } from '@app/entityV2/shared/EntityContext';
import { EmptyTab } from '@app/entityV2/shared/components/styled/EmptyTab';
import { EntityTabPath } from '@app/entityV2/shared/constants';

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

const ContentArea = styled.div`
    display: flex;
    flex-direction: column;
    gap: 12px;
`;

export default function GlossaryRelatedTerms() {
    const { t } = useTranslation('entity.types');
    const { t: tc } = useTranslation('common.actions');
    const { urn } = useEntityData();
    const routeToTab = useRouteToTab();
    const location = useLocation();
    const [showAddModal, setShowAddModal] = useState(false);
    const { groups, items, total, loaded, loading, failed, loadMore } = useTermRelationships(urn);
    const { requestRemove, removeConfirmationModal } = useRemoveTermRelationship();
    const { canEdit } = useTermRelationshipPrivileges();

    const filterParam = [queryString.parse(location.search).filter].flat()[0] || undefined;
    const selectedGroup = groups.find((group) => group.key === filterParam);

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

    // Once loaded, drop a filter in the URL that this term has no relationships for.
    const isStaleFilter = loaded && !!filterParam && !selectedGroup;
    useEffect(() => {
        if (isStaleFilter) setSelectedFilter(undefined);
    }, [isStaleFilter, setSelectedFilter]);

    const visibleItems = selectedGroup ? items.filter((item) => item.groupKey === selectedGroup.key) : items;
    const hasMore = selectedGroup ? selectedGroup.hasMore : groups.some((group) => group.hasMore);

    if (!loaded && !failed) {
        return <Loader />;
    }

    return (
        <Wrapper data-testid="related-terms-tab">
            {total > 0 && (
                <FilterRow>
                    <RelationshipTypePill
                        label={t('glossaryTerm.allRelationshipsFilter')}
                        count={total}
                        size="sm"
                        selected={!selectedGroup}
                        onClick={() => setSelectedFilter(undefined)}
                        dataTestId="related-terms-filter-all"
                    />
                    {groups.map((group) => (
                        <RelationshipTypePill
                            key={group.key}
                            label={getGroupLabel(group.key)}
                            groupKey={group.key}
                            count={group.count}
                            size="sm"
                            selected={selectedGroup?.key === group.key}
                            onClick={() => setSelectedFilter(selectedGroup?.key === group.key ? undefined : group.key)}
                            dataTestId={`related-terms-filter-${group.key}`}
                        />
                    ))}
                </FilterRow>
            )}

            {canEdit && (
                <div>
                    <Button
                        variant="filled"
                        size="sm"
                        onClick={() => setShowAddModal(true)}
                        data-testid="add-related-term-button"
                    >
                        {t('glossaryTerm.addTerms')}
                    </Button>
                </div>
            )}

            {failed && (
                <Text size="md" color="gray" data-testid="related-terms-error">
                    {t('glossaryTerm.relatedTermsLoadError')}
                </Text>
            )}
            {loaded && total === 0 && <EmptyTab tab="relatedTerms" />}

            {visibleItems.length > 0 && (
                <ContentArea>
                    {visibleItems.map((item) => (
                        <RelatedTerm
                            key={getItemId(item)}
                            item={item}
                            onRemove={canEdit ? (displayName) => requestRemove({ item, displayName }) : undefined}
                        />
                    ))}
                    {hasMore && (
                        <div>
                            <Button
                                variant="text"
                                onClick={() => loadMore(selectedGroup?.key)}
                                disabled={loading}
                                data-testid="load-more-related-terms"
                            >
                                {tc('showMoreCapitalized')}
                            </Button>
                        </div>
                    )}
                </ContentArea>
            )}

            {showAddModal && (
                <AddRelatedTermsModal
                    onClose={() => setShowAddModal(false)}
                    initialRelationship={selectedGroup && getRelationship(selectedGroup.key)?.outgoing}
                />
            )}
            {removeConfirmationModal}
        </Wrapper>
    );
}
