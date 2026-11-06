import { Heading, Text, Tooltip } from '@components';
import { CheckCircle } from '@phosphor-icons/react/dist/csr/CheckCircle';
import { Stop } from '@phosphor-icons/react/dist/csr/Stop';
import { XCircle } from '@phosphor-icons/react/dist/csr/XCircle';
import i18next from 'i18next';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled, { DefaultTheme, useTheme } from 'styled-components';

const SummaryHeader = styled.div`
    width: 100%;
    padding-left: 20px;
    padding-top: 20px;
    padding-bottom: 20px;
    display: flex;
    align-items: center;
    border-bottom: 1px solid ${(props) => props.theme.colors.border};
`;

const SummaryContainer = styled.div``;

const SummaryMessage = styled.div`
    display: inline-block;
    margin-left: 12px;
`;

const SummaryTitle = styled(Heading)`
    padding-bottom: 0px;
    margin-bottom: 0px;
`;

const SubtitleText = styled(Text)`
    color: ${(props) => props.theme.colors.textTertiary};
`;

type TestsSummary = {
    failing: number;
    passing: number;
    total: number;
};

type Props = {
    summary: TestsSummary;
};

const getSummaryIcon = (summary: TestsSummary, theme: DefaultTheme) => {
    if (summary.total === 0) {
        return <Stop size={28} color={theme.colors.icon} />;
    }
    if (summary.passing === summary.total) {
        return <CheckCircle size={28} color={theme.colors.iconSuccess} />;
    }
    return <XCircle size={28} color={theme.colors.iconError} />;
};

const getSummaryMessage = (summary: TestsSummary) => {
    if (summary.total === 0) {
        return i18next.t('entity.profile.tests:summary.noTestsRun');
    }
    if (summary.passing === summary.total) {
        return i18next.t('entity.profile.tests:summary.allPassing');
    }
    if (summary.failing === summary.total) {
        return i18next.t('entity.profile.tests:summary.allFailing');
    }
    return i18next.t('entity.profile.tests:summary.someFailing');
};

export const TestResultsSummary = ({ summary }: Props) => {
    const { t } = useTranslation('entity.profile.tests');
    const theme = useTheme();
    const summaryIcon = getSummaryIcon(summary, theme);
    const summaryMessage = getSummaryMessage(summary);
    const subtitleMessage = t('summary.countsSubtitle', { passing: summary.passing, failing: summary.failing });
    return (
        <SummaryHeader>
            <SummaryContainer>
                <Tooltip title={t('summary.statusTooltip')}>
                    <div style={{ display: 'flex', alignItems: 'center' }}>
                        {summaryIcon}
                        <SummaryMessage>
                            <SummaryTitle type="h5" size="lg" weight="semiBold">
                                {summaryMessage}
                            </SummaryTitle>
                            <SubtitleText type="span">{subtitleMessage}</SubtitleText>
                        </SummaryMessage>
                    </div>
                </Tooltip>
            </SummaryContainer>
        </SummaryHeader>
    );
};
