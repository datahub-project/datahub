import { Text } from '@components';
import { BookmarkSimple } from '@phosphor-icons/react/dist/csr/BookmarkSimple';
import React, { useEffect } from 'react';
import { useTranslation } from 'react-i18next';
import { useHistory } from 'react-router';

import { getDirectionLabel, getItemId } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useTermRelationships from '@app/entityV2/glossaryTerm/profile/useTermRelationships';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import EmptyContent from '@app/homeV3/module/components/EmptyContent';
import EntityItem from '@app/homeV3/module/components/EntityItem';
import LargeModule from '@app/homeV3/module/components/LargeModule';
import { useModuleContext } from '@app/homeV3/module/context/ModuleContext';
import { ModuleProps } from '@app/homeV3/module/types';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { DataHubPageModuleType } from '@types';

export default function RelatedTermsModule(props: ModuleProps) {
    const { t } = useTranslation('modules');
    const entityRegistry = useEntityRegistry();
    const history = useHistory();
    const { entityType, urn } = useEntityData();
    const { isReloading, onReloadingFinished } = useModuleContext();
    const { items, loaded, loading, refetch } = useTermRelationships(urn);

    useEffect(() => {
        if (!isReloading) return;
        refetch().finally(() => onReloadingFinished?.());
    }, [isReloading, refetch, onReloadingFinished]);

    const navigateToRelatedTermsTab = () => {
        history.push(`${entityRegistry.getEntityUrl(entityType, urn)}/${EntityTabPath.RELATED_TERMS}`);
    };

    const hasData = items.length > 0;

    return (
        <LargeModule
            {...props}
            loading={!loaded && loading}
            onClickViewAll={navigateToRelatedTermsTab}
            dataTestId="related-terms-module"
        >
            {!hasData && (
                <EmptyContent
                    icon={BookmarkSimple}
                    title={t('relatedTerms.emptyTitle')}
                    description={t('relatedTerms.emptyDescription')}
                    linkText={t('relatedTerms.emptyLink')}
                    onLinkClick={navigateToRelatedTermsTab}
                />
            )}
            {hasData &&
                items.map((item) => (
                    <EntityItem
                        entity={item.entity}
                        key={getItemId(item)}
                        moduleType={DataHubPageModuleType.RelatedTerms}
                        customDetailsRenderer={() => (
                            <Text size="sm">{getDirectionLabel(item.groupKey, item.isIncoming)}</Text>
                        )}
                    />
                ))}
        </LargeModule>
    );
}
