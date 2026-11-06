import { Checkbox, Column, EmptyState, Table } from '@components';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import {
    ActionsColumn,
    DetailsColumn,
} from '@app/entityV2/shared/tabs/Dataset/Validations/AcrylAssertionsTableColumns';
import { getEntityUrnForAssertion, getSiblingWithUrn } from '@app/entityV2/shared/tabs/Dataset/Validations/acrylUtils';
import { useOpenAssertionDetailModal } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/hooks';
import { AssertionProfileDrawer } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/AssertionProfileDrawer';

import { Assertion, AssertionRunEvent, AssertionRunStatus, DataContract } from '@types';

export const StyledTable = styled(Table)`
    td {
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
    }
    tr {
        cursor: pointer;
    }
` as typeof Table;

type AssertionsTableRow = {
    urn: string;
    lastEvaluation?: AssertionRunEvent | false | 0;
    assertion: Assertion;
};

const DetailsColumnWrapper = styled.div`
    display: flex;
    align-items: center;
    justify-content: left;
`;

const AssertionSelectCheckboxWrapper = styled.span`
    margin-right: 12px;
`;

type Props = {
    assertions: Array<Assertion>;
    contract?: DataContract;
    showMenu?: boolean;
    showSelect?: boolean;
    selectedUrns?: string[];
    onSelect?: (assertionUrn: string) => void;
    refetch?: () => void;
};

/**
 * Acryl-specific list of assertions displaying their most recent run status, their human-readable
 * description, and platform.
 */
export const AcrylAssertionsTable = ({
    assertions,
    contract,
    showMenu = true,
    showSelect = false,
    selectedUrns,
    onSelect,
    refetch,
}: Props) => {
    const { t } = useTranslation('entity.profile.validations');
    const { entityData } = useEntityData();
    const [focusAssertionUrn, setFocusAssertionUrn] = useState<string | null>(null);

    const focusedAssertion = assertions.find((assertion) => assertion.urn === focusAssertionUrn);
    const focusedEntityUrn = focusedAssertion ? getEntityUrnForAssertion(focusedAssertion) : undefined;
    const focusedAssertionEntity =
        focusedEntityUrn && entityData ? getSiblingWithUrn(entityData, focusedEntityUrn) : undefined;

    if (focusAssertionUrn && !focusedAssertion) {
        setFocusAssertionUrn(null);
    }

    useOpenAssertionDetailModal(setFocusAssertionUrn);

    const assertionsTableData = assertions.map((assertion) => ({
        urn: assertion.urn,
        type: assertion.info?.type,
        platform: assertion.platform,
        datasetAssertionInfo: assertion.info?.datasetAssertion,
        freshnessAssertionInfo: assertion.info?.freshnessAssertion,
        lastEvaluation:
            assertion.runEvents?.runEvents?.length &&
            assertion.runEvents.runEvents[0].status === AssertionRunStatus.Complete &&
            assertion.runEvents.runEvents[0],
        lastEvaluationTimeMs:
            assertion.runEvents?.runEvents?.length && assertion.runEvents.runEvents[0].timestampMillis,
        lastEvaluationResult:
            assertion.runEvents?.runEvents?.length &&
            assertion.runEvents.runEvents[0].status === AssertionRunStatus.Complete &&
            assertion.runEvents.runEvents[0].result?.type,
        lastEvaluationUrl:
            assertion.runEvents?.runEvents?.length &&
            assertion.runEvents.runEvents[0].status === AssertionRunStatus.Complete &&
            assertion.runEvents.runEvents[0].result?.externalUrl,
        assertion,
    }));

    const assertionsTableCols: Column<AssertionsTableRow>[] = [
        {
            title: '',
            key: 'details',
            render: (record) => {
                const selected = selectedUrns?.some((selectedUrn) => selectedUrn === record.urn);
                return (
                    <DetailsColumnWrapper>
                        {showSelect && (
                            <AssertionSelectCheckboxWrapper>
                                <Checkbox
                                    isChecked={!!selected}
                                    onCheckboxChange={() => onSelect?.(record.urn as string)}
                                />
                            </AssertionSelectCheckboxWrapper>
                        )}
                        <DetailsColumn
                            assertion={record.assertion}
                            contract={contract}
                            lastEvaluation={record.lastEvaluation || undefined}
                            onViewAssertionDetails={() => setFocusAssertionUrn(record.urn)}
                        />
                    </DetailsColumnWrapper>
                );
            },
        },
        {
            title: '',
            key: 'actions',
            render: (record) => {
                // TODO: Add permission for editing contract.
                return (
                    <>
                        {(showMenu && (
                            <ActionsColumn
                                assertion={record.assertion}
                                contract={contract}
                                canEditContract
                                refetch={refetch}
                            />
                        )) ||
                            undefined}
                    </>
                );
            },
        },
    ];

    return (
        <>
            <StyledTable
                columns={assertionsTableCols}
                data={assertionsTableData}
                rowKey="urn"
                rowClassName={(record) =>
                    record.urn === focusAssertionUrn
                        ? 'acryl-selected-assertions-table-row'
                        : 'acryl-assertions-table-row'
                }
                focusedRowKey={focusAssertionUrn}
                emptyState={<EmptyState title={t('assertionList.noAssertionsTitle')} size="sm" />}
                onRowClick={(record) => {
                    if (showSelect) {
                        onSelect?.(record.urn);
                    } else {
                        setFocusAssertionUrn(record.urn);
                    }
                }}
                showHeader={false}
                isBorderless
            />
            {focusAssertionUrn && focusedAssertionEntity && (
                <AssertionProfileDrawer
                    urn={focusAssertionUrn}
                    contract={contract}
                    closeDrawer={() => setFocusAssertionUrn(null)}
                    refetch={refetch}
                />
            )}
        </>
    );
};
