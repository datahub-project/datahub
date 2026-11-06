import { Icon } from '@components';
import { Plugs } from '@phosphor-icons/react/dist/csr/Plugs';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { AssertionPlatformAvatar } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionPlatformAvatar';
import { AssertionScheduleSummarySection } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/summary/schedule/AssertionScheduleSummarySection';

import { Assertion } from '@types';

const StyledApiOutlined = styled(Icon).attrs({ icon: Plugs, size: 'md' })`
    margin-right: 8px;
`;

type Props = {
    assertion: Assertion;
    showDivider?: boolean;
};

export const ProviderSummarySection = ({ assertion, showDivider = true }: Props) => {
    const { t } = useTranslation('entity.profile.validations');
    const platformName = assertion?.platform?.properties?.displayName || assertion?.platform?.name;
    const hasPlatformLogo = !!assertion?.platform?.properties?.logoUrl;
    return (
        <AssertionScheduleSummarySection
            icon={
                (hasPlatformLogo && (
                    <AssertionPlatformAvatar
                        platform={assertion.platform}
                        externalUrl={assertion?.info?.externalUrl || undefined}
                    />
                )) || <StyledApiOutlined />
            }
            title={platformName ? t('provider.providedBy', { platformName }) : t('provider.providedByFallback')}
            subtitle={platformName ? t('provider.description', { platformName }) : t('provider.descriptionFallback')}
            showDivider={showDivider}
        />
    );
};
