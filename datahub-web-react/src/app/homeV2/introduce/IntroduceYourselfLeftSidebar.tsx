import { Heading, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import datahubPlatforms from '@images/datahub-platforms.svg';
import dataHubIcon from '@images/datahublogo.png';

const Container = styled.div`
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    max-width: 470px;
    padding: 52px 65px 65px 52px;
    background: ${(props) => props.theme.colors.bgSurfaceDarker} url(${datahubPlatforms}) no-repeat bottom left;
`;

const Title = styled(Heading)`
    max-width: 240px;
    margin-bottom: 30px;
`;

const Subtitle = styled(Text)`
    width: 371px;
`;

const AcrylTitle = styled.div`
    display: flex;
    align-items: center;
    justify-content: start;
`;

export const IntroduceYourselfLeftSidebar = () => {
    const { t } = useTranslation('home.v2');
    return (
        <Container>
            <AcrylTitle>
                <img src={dataHubIcon} alt="" style={{ width: 36, verticalAlign: 'middle' }} />
            </AcrylTitle>
            <div>
                <Title type="h1" size="4xl" weight="bold">
                    {t('introduceYourself.leftSidebar.title')}
                </Title>
                <Subtitle size="lg" color="textSecondary">
                    {t('introduceYourself.leftSidebar.subTitle')}
                </Subtitle>
            </div>
        </Container>
    );
};
