import { Icon, Text } from '@components';
import { Check } from '@phosphor-icons/react/dist/csr/Check';
import { LinkSimple } from '@phosphor-icons/react/dist/csr/LinkSimple';
import React, { useState } from 'react';
import styled from 'styled-components';

import { useEntityRegistry } from '@app/useEntityRegistry';
import { resolveRuntimePath } from '@utils/runtimeBasePath';

import { EntityType } from '@types';

type Props = {
    urn: string;
    entityType: EntityType;
    text: string;
};

const SimpleMenuItem = styled.div`
    display: flex;
    align-items: center;
    gap: 12px;
`;

export function SimpleCopyLinkMenuItem({ urn, entityType, text }: Props) {
    const entityRegistry = useEntityRegistry();
    const [isClicked, setIsClicked] = useState(false);

    const copyUrl = `${window.location.origin}${resolveRuntimePath(entityRegistry.getEntityUrl(entityType, urn))}/`;

    return (
        <SimpleMenuItem
            onClick={() => {
                navigator.clipboard.writeText(copyUrl);
                setIsClicked(true);
            }}
        >
            <Icon icon={isClicked ? Check : LinkSimple} size="md" color="icon" />
            <Text color="text">{text}</Text>
        </SimpleMenuItem>
    );
}
