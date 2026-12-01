import { Skeleton } from '@components';
import React, { useContext } from 'react';
import styled from 'styled-components';

import { useUserContext } from '@app/context/useUserContext';
import { useUserPersonaTitle } from '@app/homeV2/persona/useUserPersona';
import { GreetingText } from '@app/homeV2/reference/header/GreetingText';
import { UserHeaderImage } from '@app/homeV2/reference/header/UserHeaderImage';
import OnboardingContext from '@app/onboarding/OnboardingContext';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { useShowNavBarRedesign } from '@src/app/useShowNavBarRedesign';

import { EntityType } from '@types';

const Container = styled.div`
    min-height: 240px;
    position: relative;
    display: flex;
`;

const GreetingTextWrapper = styled.div`
    color: ${(props) => props.theme.colors.textOnFillDefault};
    position: absolute;
    background: linear-gradient(180deg, transparent 7%, ${(props) => props.theme.colors.bgSurfaceDarker} 88.79%);
    width: 100%;
    height: 100%;
    display: flex;
    opacity: 0.8;
`;

const SmallSkeletonButton = styled(Skeleton.Button)`
    margin: 20px 20px 0 20px;
`;

export const UserHeader = () => {
    const entityRegistry = useEntityRegistry();
    const { user } = useUserContext();
    const photoUrl = user?.editableProperties?.pictureLink || undefined;
    const displayName = user && entityRegistry.getDisplayName(EntityType.CorpUser, user);
    const maybeRole = useUserPersonaTitle();
    const { isUserInitializing } = useContext(OnboardingContext);
    const showNavBarRedesign = useShowNavBarRedesign();

    if (showNavBarRedesign) {
        return isUserInitializing || !user ? (
            <SmallSkeletonButton shape="square" size="lg" active width="calc(100% - 40px)" height={48} />
        ) : (
            <GreetingText role={maybeRole} />
        );
    }

    return (
        <Container>
            {isUserInitializing || !user ? (
                <Skeleton.Button shape="square" size="lg" active block height={240} />
            ) : (
                <>
                    <UserHeaderImage photoUrl={photoUrl} displayName={displayName || undefined} />
                    <GreetingTextWrapper>
                        <GreetingText role={maybeRole} />
                    </GreetingTextWrapper>
                </>
            )}
        </Container>
    );
};
