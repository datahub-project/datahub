import { Card, Divider, Icon, Text } from '@components';
import { Clock } from '@phosphor-icons/react/dist/csr/Clock';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { DataContractSummaryFooter } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/DataContractSummaryFooter';
import { FreshnessScheduleSummary } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/FreshnessScheduleSummary';

import { FreshnessContract } from '@types';

const Container = styled.div`
    padding: 28px;
`;

const TitleText = styled(Text)`
    margin-bottom: 20px;
`;

const ThinDivider = styled(Divider)`
    margin: 0px;
`;

type Props = {
    contracts: FreshnessContract[];
    showAction?: boolean;
};

export const FreshnessContractSummary = ({ contracts, showAction = false }: Props) => {
    const { t } = useTranslation('entity.profile.validations');
    // TODO: Support multiple per-asset contracts.
    const firstContract = (contracts.length && contracts[0]) || undefined;
    const assertionDefinition = firstContract?.assertion?.info?.freshnessAssertion?.schedule;

    return (
        <Container>
            <TitleText type="div" color="textTertiary">
                {t('contractSection.freshness')}
            </TitleText>
            <Card
                width="100%"
                isCardClickable={false}
                icon={<Icon icon={Clock} size="lg" color="gray" />}
                title={t('freshnessContract.updateFrequency')}
            >
                {assertionDefinition ? (
                    <Text type="div" weight="bold">
                        <FreshnessScheduleSummary definition={assertionDefinition} />
                    </Text>
                ) : (
                    <Text type="div">{t('freshnessContract.noContractFound')}</Text>
                )}
                <ThinDivider />
                <DataContractSummaryFooter
                    assertions={(firstContract && [firstContract?.assertion]) || []}
                    passingText={t('contractStatus.passingText.freshness')}
                    failingText={t('contractStatus.failingText.freshness')}
                    errorText={t('contractStatus.errorText.freshness')}
                    actionText={t('contractStatus.action.viewFreshness')}
                    showAction={showAction}
                />
            </Card>
        </Container>
    );
};
