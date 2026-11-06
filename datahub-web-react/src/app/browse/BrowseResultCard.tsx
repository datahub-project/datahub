import { Card, Text } from '@components';
import { ArrowRight } from '@phosphor-icons/react/dist/csr/ArrowRight';
import { Folder } from '@phosphor-icons/react/dist/csr/Folder';
import React from 'react';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import { singularizeCollectionName } from '@app/entityV2/shared/utils';

const CountGroup = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
`;

interface BrowseResultProps {
    url: string;
    name: string;
    count?: number | undefined;
    type: string;
    onClick?: () => void;
}

export default function BrowseResultCard({ url, count, name, type, onClick }: BrowseResultProps) {
    let displayType = type;
    if (count === 1) {
        displayType = singularizeCollectionName(type);
    }
    return (
        <Link to={url} onClick={onClick}>
            <Card
                width="100%"
                icon={<Folder width={28} />}
                title={name}
                button={
                    <CountGroup>
                        {count && (
                            <Text type="span" weight="bold">
                                {count} {displayType}
                            </Text>
                        )}
                        <ArrowRight />
                    </CountGroup>
                }
            />
        </Link>
    );
}
