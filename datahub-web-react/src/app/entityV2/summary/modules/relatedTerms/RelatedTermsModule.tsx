import { Text } from '@components';
import { BookmarkSimple } from '@phosphor-icons/react/dist/csr/BookmarkSimple';
import React, { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory } from 'react-router';

import { getDirectionLabel, getGroupPill } from '@app/entityV2/glossaryTerm/profile/relationshipGroupDisplay';
import { getItemId } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useTermRelationshipGroups from '@app/entityV2/glossaryTerm/profile/useTermRelationshipGroups';
import useTermRelationshipPrivileges from '@app/entityV2/glossaryTerm/profile/useTermRelationshipPrivileges';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import EmptyContent from '@app/homeV3/module/components/EmptyContent';
import EntityItem from '@app/homeV3/module/components/EntityItem';
import LargeModule from '@app/homeV3/module/components/LargeModule';
import { useModuleContext } from '@app/homeV3/module/context/ModuleContext';
import { ModuleProps } from '@app/homeV3/module/types';
import RelationshipTypePill from '@app/ontologyGraph/RelationshipTypePill';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { DataHubPageModuleType } from '@types';

export default function RelatedTermsModule(props: ModuleProps) {
    const { t } = useTranslation('modules');
    const { t: te } = useTranslation('entity.types');
    const entityRegistry = useEntityRegistry();
    const history = useHistory();
    const { entityType, urn } = useEntityData();
    const { groups, items, loaded, failed, refetch } = useTermRelationshipGroups(urn);
    const { canAdd } = useTermRelationshipPrivileges();
    const { isReloading, onReloadingFinished } = useModuleContext();

    useEffect(() => {
        if (!isReloading) return;
        refetch()
            .catch((error: unknown) => console.error('Failed to reload related terms', error))
            .finally(() => onReloadingFinished?.());
    }, [isReloading, refetch, onReloadingFinished]);

    const navigateToRelatedTermsTab = () => {
        history.push(`${entityRegistry.getEntityUrl(entityType, urn)}/${EntityTabPath.RELATED_TERMS}`);
    };

    const groupByKey = new Map(groups.map((group) => [group.key, group]));
    const allEntries = items.flatMap((item) => {
        const { entity, isIncoming } = item;
        const group = groupByKey.get(item.groupKey);
        if (!entity || !group) return [];
        return [
            { entity, id: getItemId(item), typeLabel: getDirectionLabel(group, isIncoming), pill: getGroupPill(group) },
        ];
    });

    const hasData = allEntries.length > 0;

    return (
        <LargeModule
            {...props}
            loading={!loaded && !failed}
            onClickViewAll={navigateToRelatedTermsTab}
            dataTestId="related-terms-module"
        >
            {failed && (
                <Text size="md" color="gray" data-testid="related-terms-module-error">
                    {te('glossaryTerm.relatedTermsLoadError')}
                </Text>
            )}
            {!hasData && !failed && (
                <EmptyContent
                    icon={BookmarkSimple}
                    title={t('relatedTerms.emptyTitle')}
                    description={t('relatedTerms.emptyDescription')}
                    linkText={canAdd ? t('relatedTerms.emptyLink') : undefined}
                    onLinkClick={navigateToRelatedTermsTab}
                />
            )}
            {hasData &&
                allEntries.map(({ entity, id, typeLabel, pill }) => (
                    <EntityItem
                        entity={entity}
                        key={id}
                        moduleType={DataHubPageModuleType.RelatedTerms}
                        customDetailsRenderer={() => <RelationshipTypePill label={typeLabel} size="sm" {...pill} />}
                    />
                ))}
        </LargeModule>
    );
}
