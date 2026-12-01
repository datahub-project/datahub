import { OverflowText, Text } from '@components';
import React from 'react';
import styled from 'styled-components';

import EntityIcon from '@app/entityV2/shared/components/styled/EntityIcon';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Entity } from '@types';

const SelectedEntityWrapper = styled(Text).attrs({ type: 'div', size: 'md' })`
    display: flex;
    align-items: center;
    overflow: hidden;
`;

const IconWrapper = styled.span`
    margin-right: 4px;
    display: flex;
`;

const NameWrapper = styled(OverflowText)`
    margin-right: 4px;
`;

interface Props {
    entity: Entity;
}

export default function SelectedEntity({ entity }: Props) {
    const entityRegistry = useEntityRegistry();
    const displayName = entityRegistry.getDisplayName(entity.type, entity);

    return (
        <SelectedEntityWrapper>
            <IconWrapper>
                <EntityIcon entity={entity} />
            </IconWrapper>
            <NameWrapper text={displayName} />
        </SelectedEntityWrapper>
    );
}
