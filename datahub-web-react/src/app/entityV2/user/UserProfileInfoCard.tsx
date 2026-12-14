import { Avatar } from '@components';
import { Col } from 'antd';
import React, { useState } from 'react';
import styled from 'styled-components';

import { AvatarType } from '@components/components/AvatarStack/types';

import {
    CustomAvatarContainer,
    EditProfileButtonContainer,
    GradientContainer,
    UserInfo,
    WhiteEditOutlinedIconStyle,
} from '@app/entityV2/shared/SidebarStyledComponents';
import SectionActionButton from '@app/entityV2/shared/containers/profile/sidebar/SectionActionButton';
import { UserBasicInfoContainer } from '@app/entityV2/user/UserBasicInfoContainer';
import UserEditProfileModal from '@app/entityV2/user/UserEditProfileModal';

import { EntityRelationship, SearchResults } from '@types';

const ProfileAvatarWrapper = styled.div`
    position: relative;
    z-index: 2;
`;

export type SidebarData = {
    photoUrl: string | undefined;
    avatarName: string | undefined;
    name: string | undefined;
    role: string | undefined;
    team: string | undefined;
    country: string | undefined;
    manager: { urn: string; name: string } | undefined;
    email: string | undefined;
    slack: string | undefined;
    phone: string | undefined;
    aboutText: string | undefined;
    groupsDetails: Array<EntityRelationship>;
    ownershipResults: SearchResults | undefined;
    urn: string | undefined;
    dataHubRoles: Array<EntityRelationship>;
};

type Props = {
    sidebarData: SidebarData;
    refetch: () => void;
    dataHubRoleName: string;
    isProfileOwner: boolean;
};

export const UserProfileInfoCard = ({ sidebarData, refetch, dataHubRoleName, isProfileOwner }: Props) => {
    const { name, avatarName, email, phone, photoUrl, role, slack, team, country, manager, urn } = sidebarData;

    const [editProfileModal, showEditProfileModal] = useState(false);

    const getEditModalData = {
        urn,
        name,
        title: role,
        team,
        email,
        image: photoUrl,
        slack,
        phone,
    };

    return (
        <>
            <CustomAvatarContainer>
                <GradientContainer />
                <UserInfo>
                    <Col xxl={8} xl={10} lg={24} md={24} sm={24} xs={24}>
                        <ProfileAvatarWrapper>
                            <Avatar name={avatarName || ''} imageUrl={photoUrl} type={AvatarType.user} size="3xl" />
                        </ProfileAvatarWrapper>
                    </Col>
                    <Col xxl={14} xl={10} lg={18} md={18} sm={18} xs={18}>
                        <UserBasicInfoContainer
                            name={name}
                            dataHubRoleName={dataHubRoleName}
                            email={email}
                            role={role}
                            slack={slack}
                            phone={phone}
                            team={team}
                            country={country}
                            manager={manager}
                        />
                    </Col>
                    {isProfileOwner && (
                        <EditProfileButtonContainer className="edit-button-container">
                            <SectionActionButton
                                button={<WhiteEditOutlinedIconStyle />}
                                onClick={(event) => {
                                    showEditProfileModal(true);
                                    event.stopPropagation();
                                }}
                            />
                        </EditProfileButtonContainer>
                    )}
                </UserInfo>
            </CustomAvatarContainer>
            {/* Modal */}
            <UserEditProfileModal
                visible={editProfileModal}
                onClose={() => showEditProfileModal(false)}
                onSave={() => {
                    refetch();
                }}
                editModalData={getEditModalData}
            />
        </>
    );
};
