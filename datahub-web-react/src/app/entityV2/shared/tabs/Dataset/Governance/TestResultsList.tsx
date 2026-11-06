import { Button, Divider, EmptyState, Heading, Pill, Table, Text, Tooltip } from '@components';
import { CheckCircle } from '@phosphor-icons/react/dist/csr/CheckCircle';
import { Copy } from '@phosphor-icons/react/dist/csr/Copy';
import { Prohibit } from '@phosphor-icons/react/dist/csr/Prohibit';
import { XCircle } from '@phosphor-icons/react/dist/csr/XCircle';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { getResultText } from '@app/entityV2/shared/tabs/Dataset/Governance/testUtils';

import { TestResult, TestResultType } from '@types';

const ResultContainer = styled.div`
    display: flex;
    align-items: center;
    justify-content: left;
`;

const TestResultsContainer = styled.div`
    padding: 20px;
`;

const TestName = styled(Heading)`
    margin: 0 0 4px 0;
    padding: 0px;
`;

const TitleHeading = styled(Heading)`
    margin-bottom: 8px;
`;

const DescriptionRow = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
`;

const SecondaryText = styled(Text)`
    color: ${(props) => props.theme.colors.textTertiary};
`;

type ResultsTableRow = {
    urn?: string;
    name?: string;
    category?: string;
    description?: string | null;
    resultType?: TestResultType;
};

function getResultPillProps(resultType?: TestResultType) {
    switch (resultType) {
        case TestResultType.Success:
            return { color: 'green' as const, leftIcon: CheckCircle };
        case TestResultType.Failure:
            return { color: 'red' as const, leftIcon: XCircle };
        default:
            return { color: 'gray' as const, leftIcon: Prohibit };
    }
}

type Props = {
    title: string;
    results: Array<TestResult>;
};

export const TestResultsList = ({ title, results }: Props) => {
    const { t } = useTranslation('entity.profile.tests');
    const { t: tc } = useTranslation(['entity.profile.queries', 'shared.misc']);
    const resultsTableData: ResultsTableRow[] = results.map((result) => ({
        urn: result.test?.urn,
        name: result?.test?.name,
        category: result?.test?.category,
        description: result?.test?.description,
        resultType: result.type,
    }));

    const resultsTableCols = [
        {
            title: '',
            key: 'result',
            render: (record: ResultsTableRow) => {
                const resultText =
                    (record.resultType && getResultText(record.resultType)) || t('testResults.noEvaluations');
                return (
                    <ResultContainer>
                        <div>
                            <Pill
                                label={resultText}
                                variant="outline"
                                size="sm"
                                clickable={false}
                                {...getResultPillProps(record.resultType)}
                            />
                        </div>
                        <div style={{ width: '100%', display: 'flex', justifyContent: 'space-between' }}>
                            <div style={{ marginLeft: 8 }}>
                                <TestName type="h5" size="lg" weight="semiBold">
                                    {record.name}
                                </TestName>
                                <DescriptionRow>
                                    <SecondaryText type="span">{record.category}</SecondaryText>
                                    <Divider type="vertical" />
                                    {record.description ? (
                                        <Text type="span">{record.description}</Text>
                                    ) : (
                                        <SecondaryText type="span">
                                            {tc('entity.profile.queries:queryCard.noDescription')}
                                        </SecondaryText>
                                    )}
                                </DescriptionRow>
                            </div>
                            {navigator.clipboard && (
                                <Tooltip title={tc('shared.misc:copyUrn.tooltip')}>
                                    <Button
                                        variant="outline"
                                        color="gray"
                                        size="sm"
                                        icon={{ icon: Copy }}
                                        aria-label={tc('shared.misc:copyUrn.tooltip')}
                                        onClick={() => {
                                            if (record.urn) navigator.clipboard.writeText(record.urn);
                                        }}
                                    />
                                </Tooltip>
                            )}
                        </div>
                    </ResultContainer>
                );
            },
        },
    ];

    return (
        <TestResultsContainer>
            <TitleHeading type="h5" size="lg" weight="semiBold">
                {title}
            </TitleHeading>
            <Table
                columns={resultsTableCols}
                data={resultsTableData}
                rowKey="urn"
                emptyState={<EmptyState title={t('testResults.empty')} size="sm" />}
                showHeader={false}
            />
        </TestResultsContainer>
    );
};
