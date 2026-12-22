import ResizeObserver from '@rc-component/resize-observer';
import React, { useCallback, useState } from 'react';
import styled from 'styled-components';

import { Pagination } from '@components/components/Pagination';
import { Table } from '@components/components/Table';
import { SortingState } from '@components/components/Table/types';

import { useAssertionsTableColumns } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionList/hooks';
import { AssertionListTableRow } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionList/types';
import { mapAssertionDataToTableProperties } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionList/utils';
import { Assertion, DataContract } from '@src/types.generated';

const HEADER_AND_PAGINATION_HEIGHT_PX = 46;

const TableContainer = styled.div`
    overflow: hidden;
    height: 100%;
    max-height: 100%;
`;

const TableWrapper = styled.div`
    display: flex;
    flex-direction: column;
    height: 100%;
    .acryl-assertion-list-table-pagination {
        margin-bottom: 0;
    }
`;

type Props = {
    assertions: Assertion[];
    refetch: () => void;
    contract: DataContract | undefined;
    page: number;
    setPage: (page: number) => void;
    pageSize: number;
    totalAssertions: number;
    loading: boolean;
    onSortColumnChange: (sorter: { sortColumn: string; sortOrder: SortingState }) => void;
    focusedAssertionUrn: string | null;
    onFocusAssertion: (urn: string) => void;
};

export const AcrylAssertionListTable = ({
    assertions,
    refetch,
    contract,
    page,
    setPage,
    pageSize,
    totalAssertions,
    loading,
    onSortColumnChange,
    focusedAssertionUrn,
    onFocusAssertion,
}: Props) => {
    const [tableHeight, setTableHeight] = useState(0);

    // get columns data from the custom hooks
    const assertionsTableCols = useAssertionsTableColumns({
        contract,
        refetch,
    });

    const rowClassName = (record): string => {
        if (record.groupName) {
            return 'group-header';
        }
        if (record.urn === focusedAssertionUrn) {
            return 'acryl-selected-table-row';
        }
        return 'acryl-assertions-table-row';
    };

    const assertionRows = mapAssertionDataToTableProperties(assertions);

    const handleRowClick = useCallback(
        (record: AssertionListTableRow) => {
            onFocusAssertion(record.urn);
        },
        [onFocusAssertion],
    );

    const handleSortColumnChange = useCallback(
        ({ sortColumn, sortOrder }: { sortColumn: string; sortOrder: SortingState }) => {
            onSortColumnChange({ sortColumn, sortOrder });
        },
        [onSortColumnChange],
    );

    return (
        <TableContainer data-testid="assertions-table">
            <ResizeObserver
                onResize={(dimensions) => setTableHeight(dimensions.height - HEADER_AND_PAGINATION_HEIGHT_PX)}
            >
                <TableWrapper>
                    <Table<AssertionListTableRow>
                        columns={assertionsTableCols}
                        data={assertionRows}
                        showHeader
                        isLoading={loading}
                        isScrollable
                        maxHeight={`${tableHeight}px`}
                        onRowClick={handleRowClick}
                        rowClassName={rowClassName}
                        handleSortColumnChange={handleSortColumnChange}
                        rowKey="urn"
                        rowDataTestId={() => 'assertion-row'}
                    />
                    <Pagination
                        currentPage={page}
                        itemsPerPage={pageSize}
                        total={totalAssertions}
                        onPageChange={(newPage) => {
                            setPage(newPage);
                        }}
                        loading={loading}
                        className="acryl-assertion-list-table-pagination"
                    />
                </TableWrapper>
            </ResizeObserver>
        </TableContainer>
    );
};
