import { Button, Card, Carousel, Icon, Tooltip } from '@components';
import { Bell } from '@phosphor-icons/react/dist/csr/Bell';
import { X } from '@phosphor-icons/react/dist/csr/X';
import React, { useContext, useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import analytics, { EventType, HomePageModule } from '@app/analytics';
import { useUserContext } from '@app/context/useUserContext';
import { Announcement } from '@app/homeV2/action/announcement/Announcement';
import { useGetUnseenAnnouncements } from '@app/homeV2/action/announcement/useGetUnseenAnnouncements';
import AnnouncementsSkeleton from '@app/homeV2/content/tabs/announcements/AnnouncementsSkeleton';
import { useUpdateLastViewedAnnouncementTime } from '@app/homeV2/shared/updateLastViewedAnnouncementTime';
import OnboardingContext from '@app/onboarding/OnboardingContext';

const StyledCarousel = styled(Carousel)`
    padding: 12px 0px 20px 0px;
    overflow: hidden;

    /* alchemy Carousel centers slides with a 200px min height; announcements are left-aligned and sized to content */
    && .slick-slide {
        display: block;
        min-height: 0;
        text-align: left;
    }
`;

type Props = {
    setHasAnnouncements?: (value: boolean) => void;
};

export const Announcements = ({ setHasAnnouncements }: Props) => {
    const { t } = useTranslation('home.v2');
    const { user } = useUserContext();
    const { announcements, loading } = useGetUnseenAnnouncements();
    const { updateLastViewedAnnouncementTime } = useUpdateLastViewedAnnouncementTime();

    const { isUserInitializing } = useContext(OnboardingContext);

    const sortedAnnouncements = announcements.sort((a, b) => {
        return b?.lastModified?.time - a?.lastModified?.time;
    });

    const [hidden, setHidden] = useState(false);

    const hideAnnouncements = () => {
        if (!user?.urn) return;
        updateLastViewedAnnouncementTime(user?.urn);
        setHidden(true);
        analytics.event({
            type: EventType.HomePageClick,
            module: HomePageModule.Announcements,
            value: 'close',
        });
    };

    useEffect(() => {
        setHasAnnouncements?.(!hidden && !!sortedAnnouncements.length);
    }, [setHasAnnouncements, hidden, sortedAnnouncements.length]);

    if (hidden || !sortedAnnouncements.length) {
        return null;
    }

    if (isUserInitializing || loading) {
        return (
            <Card width="380px" isCardClickable={false}>
                <AnnouncementsSkeleton />
            </Card>
        );
    }

    return (
        <Card
            width="380px"
            isCardClickable={false}
            dataTestId="v2-home-page-announcements"
            icon={<Icon icon={Bell} color="textSuccess" size="lg" />}
            title={t('announcements.title')}
            button={
                <Tooltip placement="left" showArrow={false} title={t('announcements.hideTooltip')}>
                    <Button
                        variant="text"
                        color="gray"
                        isCircle
                        icon={{ icon: X, size: 'sm' }}
                        onClick={hideAnnouncements}
                    />
                </Tooltip>
            }
        >
            <StyledCarousel autoplaySpeed={8000} autoplay>
                {sortedAnnouncements.map((announcement) => (
                    <Announcement
                        key={`${announcement.content.title}-${announcement.content.description}`}
                        announcement={announcement}
                    />
                ))}
            </StyledCarousel>
        </Card>
    );
};
