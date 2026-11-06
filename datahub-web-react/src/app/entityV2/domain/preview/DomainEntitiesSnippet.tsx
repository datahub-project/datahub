import { Text } from '@components';
import { Database } from '@phosphor-icons/react/dist/csr/Database';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { IconStyleType } from '@app/entityV2/Entity';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { SearchResultFields_Domain_Fragment } from '@graphql/search.generated';
import { EntityType } from '@types';

const Wrapper = styled(Text).attrs({ type: 'div', size: 'sm', color: 'textSecondary' })`
    display: flex;
    align-items: center;

    svg {
        margin-right: 4px;
    }
`;

const StyledDivider = styled.span`
    display: inline-block;
    width: 1px;
    height: 12px;
    background-color: currentColor;
    opacity: 0.3;
    margin: 0 8px;
    vertical-align: middle;
`;

interface Props {
    domain: SearchResultFields_Domain_Fragment;
}

export default function DomainEntitiesSnippet({ domain }: Props) {
    const { t } = useTranslation('entity.types');
    const entityRegistry = useEntityRegistry();
    const entityCount = domain.entities?.total || 0;
    const subDomainCount = domain.children?.total || 0;
    const dataProductCount = domain.dataProducts?.total || 0;

    return (
        <Wrapper>
            <Database size={12} color="currentColor" /> {t('domain.entitiesCount', { count: entityCount })}
            <StyledDivider />
            {entityRegistry.getIcon(EntityType.Domain, 12, IconStyleType.ACCENT)}{' '}
            {t('domain.subDomainsCount', { count: subDomainCount })}
            <StyledDivider />
            {entityRegistry.getIcon(EntityType.DataProduct, 12, IconStyleType.ACCENT)}{' '}
            {t('domain.dataProductsCount', { count: dataProductCount })}
        </Wrapper>
    );
}
