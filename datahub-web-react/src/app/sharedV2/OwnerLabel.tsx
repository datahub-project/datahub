import { Avatar, Text } from '@components';
import React from 'react';
import styled from 'styled-components';

import { AvatarType } from '@components/components/AvatarStack/types';

import { EntityType } from '@types';

const OwnerContainerWrapper = styled.div`
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 2px;
`;

const OwnerContentWrapper = styled.div`
    display: flex;
    justify-content: center;
    align-items: center;
    gap: 4px;
`;

type Props = {
    name: string;
    avatarUrl: string | undefined;
    type: EntityType;
    corpUserId?: string;
    corpUserTitle?: string;
    corpUserDepartmentName?: string;
};

export const OwnerLabel = ({ name, avatarUrl, type, corpUserId, corpUserTitle, corpUserDepartmentName }: Props) => {
    const subHeader = [corpUserId, corpUserTitle, corpUserDepartmentName].filter(Boolean).join(' - ');
    const avatarType = type === EntityType.CorpGroup ? AvatarType.group : AvatarType.user;

    return (
        <OwnerContainerWrapper>
            <OwnerContentWrapper>
                <Avatar name={name} imageUrl={avatarUrl} type={avatarType} />
                <div>
                    <Text color="text">{name}</Text>
                    {subHeader && (
                        <Text size="sm" color="text">
                            {subHeader}
                        </Text>
                    )}
                </div>
            </OwnerContentWrapper>
        </OwnerContainerWrapper>
    );
};
