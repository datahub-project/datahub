import { Skeleton, SkeletonButtonProps } from '@components';
import React, { useContext } from 'react';
import { useTranslation } from 'react-i18next';

import analytics, { EventType, HomePageModule } from '@app/analytics';
import { useUserContext } from '@app/context/useUserContext';
import { HorizontalListSkeletons } from '@app/homeV2/content/HorizontalListSkeletons';
import { Section } from '@app/homeV2/content/tabs/discovery/sections/Section';
import { PlatformCard } from '@app/homeV2/content/tabs/discovery/sections/platform/PlatformCard';
import { useGetPlatforms } from '@app/homeV2/content/tabs/discovery/sections/platform/useGetPlatforms';
import OnboardingContext from '@app/onboarding/OnboardingContext';
import { HOME_PAGE_PLATFORMS_ID } from '@app/onboarding/config/HomePageOnboardingConfig';
import { useUpdateEducationStepsAllowList } from '@app/onboarding/useUpdateEducationStepsAllowList';
import { Carousel } from '@app/sharedV2/carousel/Carousel';

const SkeletonCard = (props: SkeletonButtonProps) => <Skeleton.Button {...props} width={180} height={83} />;

export const Platforms = () => {
    const { t } = useTranslation('home.v2');
    const { user } = useUserContext();
    const { platforms, loading } = useGetPlatforms();
    const { isUserInitializing } = useContext(OnboardingContext);

    useUpdateEducationStepsAllowList(!!platforms.length, HOME_PAGE_PLATFORMS_ID);

    const handlePlatformClick = (platformUrn: string) => {
        analytics.event({
            type: EventType.HomePageClick,
            module: HomePageModule.Discover,
            section: 'Platforms',
            value: platformUrn,
        });
    };

    const showSkeleton = isUserInitializing || !user || loading;

    return (
        <div id={HOME_PAGE_PLATFORMS_ID}>
            {showSkeleton && <HorizontalListSkeletons Component={SkeletonCard} />}
            {!showSkeleton && !!platforms.length && (
                <Section title={t('platforms.title')}>
                    <Carousel>
                        {platforms.map((platform) => (
                            // eslint-disable-next-line
                            <span
                                key={platform.platform.urn}
                                onClick={() => handlePlatformClick(platform.platform.urn)}
                            >
                                <PlatformCard platform={platform.platform} count={platform.count} />
                            </span>
                        ))}
                    </Carousel>
                </Section>
            )}
        </div>
    );
};
