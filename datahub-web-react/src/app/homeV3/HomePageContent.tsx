import React from 'react';

import { Announcements } from '@app/homeV3/announcements/Announcements';
import EditDefaultTemplateBar from '@app/homeV3/settings/EditDefaultTemplateBar';
import HomePageSettingsButtonWrapper from '@app/homeV3/settings/HomePageSettingsButtonWrapper';
import { CenteredContainer, ContentContainer, ContentDiv } from '@app/homeV3/styledComponents';
import Template from '@app/homeV3/template/Template';
import HomeTiles from '@app/homeV3/tiles/HomeTiles';

const HomePageContent = () => {
    return (
        <ContentContainer>
            <CenteredContainer data-testid="modules-container">
                <ContentDiv>
                    <HomePageSettingsButtonWrapper />
                    <Announcements />
                    <HomeTiles />
                    <Template />
                    <EditDefaultTemplateBar />
                </ContentDiv>
            </CenteredContainer>
        </ContentContainer>
    );
};

export default HomePageContent;
