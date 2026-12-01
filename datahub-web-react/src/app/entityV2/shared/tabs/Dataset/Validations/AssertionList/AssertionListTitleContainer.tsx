import { Heading, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

const AssertionTitleContainer = styled.div`
    display: flex;
    justify-content: space-between;
    align-items: center;
`;

export const AssertionListTitleContainer = () => {
    const { t } = useTranslation('entity.profile.validations');
    return (
        <AssertionTitleContainer>
            <div className="left-section">
                <Heading type="h4" size="2xl" weight="semiBold">
                    {t('assertionList.assertionsTitle')}
                </Heading>
                <Text type="span" color="textSecondary">
                    {t('assertionList.subtitle')}
                </Text>
            </div>
        </AssertionTitleContainer>
    );
};
