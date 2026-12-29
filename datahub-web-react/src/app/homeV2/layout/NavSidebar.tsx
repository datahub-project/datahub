import { Avatar } from '@components';
import { Skeleton } from 'antd';
import React, { useContext } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import { AvatarType } from '@components/components/AvatarStack/types';

import { useUserContext } from '@app/context/useUserContext';
import { NavLinks } from '@app/homeV2/layout/NavLinks';
import OnboardingContext from '@app/onboarding/OnboardingContext';
import { useAppConfig } from '@app/useAppConfig';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { EntityType } from '@types';

import AcrylIcon from '@images/acryl-light-mark.svg?react';

const Container = styled.div`
    height: 100vh;
    padding: 12px;
    background-color: none;
`;

const Content = styled.div`
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: space-between;
    background-color: ${(props) => props.theme.colors.bgSurfaceBrand};
    border-radius: 32px;
    height: 100%;
    width: 52px;
`;

const Icon = styled.div`
    display: flex;
    align-items: center;
    justify-content: center;
    margin-top: 3px;
    width: 44px;
    height: 44px;
    border-radius: 38px;
    border: 1px solid ${(props) => props.theme.colors.borderBrand};
    background: ${(props) => props.theme.colors.buttonFillBrand};
    box-shadow: ${(props) => props.theme.colors.shadowSm};
    margin-bottom: 10px;

    & svg {
        height: 22px;
    }
`;

const CustomLogo = styled.img`
    object-fit: contain;
    max-height: 26px;
    max-width: 26px;
    min-height: 20px;
    min-width: 20px;
`;

const Spacer = styled.div`
    flex: 1;
`;

const UserIcon = styled.div`
    display: flex;
    align-items: center;
    justify-content: center;
    width: 44px;
    height: 44px;
    border-radius: 38px;
    overflow: hidden;
    margin-bottom: 3px;
    box-shadow: ${(props) => props.theme.colors.shadowSm};
`;

const SkeletonButton = styled(Skeleton.Button)`
    /* antd 6 puts className on the wrapper only; size the inner block too, as antd 5 did */
    &&&,
    &&& > .ant-skeleton-button {
        margin-top: 3px;
        width: 44px;
        height: 44px;
        margin-bottom: 10px;
    }
`;

const DEFAULT_LOGO = 'assets/logos/acryl-dark-mark.svg';

const NavSkeleton = () => {
    return (
        <>
            <SkeletonButton active shape="circle" />
            <SkeletonButton active shape="circle" style={{ height: '380px', borderRadius: '48px' }} />
            <Spacer />
            <UserIcon>
                <SkeletonButton active shape="circle" />
            </UserIcon>
        </>
    );
};

export const NavSidebar = () => {
    const { t } = useTranslation('home.v2');
    const appConfig = useAppConfig();
    const entityRegistry = useEntityRegistry();
    const userContext = useUserContext();
    const { urn, user } = userContext;
    const { isUserInitializing } = useContext(OnboardingContext);

    const customLogoUrl = appConfig.config.visualConfig.logoUrl;
    const hasCustomLogo = customLogoUrl && customLogoUrl !== DEFAULT_LOGO;

    const logoComponent = hasCustomLogo ? <CustomLogo alt={t('navBar.logoAlt')} src={customLogoUrl} /> : <AcrylIcon />;

    return (
        <Container>
            <Content>
                {isUserInitializing || !appConfig.loaded || !userContext.loaded ? (
                    <NavSkeleton />
                ) : (
                    <>
                        <Link to="/">
                            <Icon data-testid="datahub-logo-svg">{appConfig.loaded ? logoComponent : undefined}</Icon>
                        </Link>
                        <NavLinks />
                        <Spacer />
                        <UserIcon>
                            <Link to={`/${entityRegistry.getPathName(EntityType.CorpUser)}/${urn}`}>
                                <Avatar
                                    name={user?.editableProperties?.displayName || ''}
                                    imageUrl={user?.editableProperties?.pictureLink || undefined}
                                    type={AvatarType.user}
                                    size="xl"
                                />
                            </Link>
                        </UserIcon>
                    </>
                )}
            </Content>
        </Container>
    );
};
