import { Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { useBaseEntity } from '@app/entityV2/shared/EntityContext';
import { SidebarSection } from '@app/entityV2/shared/containers/profile/sidebar/SidebarSection';

import { QueryEntity } from '@types';

const ContentWrapper = styled(Text).attrs({ type: 'div', size: 'sm', color: 'textSecondary' })``;

export default function SidebarQueryDescriptionSection() {
    const { t } = useTranslation('entity.shared.containers');
    const baseEntity = useBaseEntity<{ entity: QueryEntity }>();

    if (!baseEntity?.entity?.properties?.description) {
        return null;
    }

    return (
        <SidebarSection
            title={t('sidebar.query.descriptionTitle')}
            content={
                <>
                    <ContentWrapper>{baseEntity?.entity?.properties?.description}</ContentWrapper>
                </>
            }
        />
    );
}
