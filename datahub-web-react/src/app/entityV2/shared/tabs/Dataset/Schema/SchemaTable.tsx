import { Table } from '@components';
import React, { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocation } from 'react-router-dom';
import { useDebounce } from 'react-use';
import styled from 'styled-components';

import { Column, SortState, SortingState, TableHandle } from '@components/components/Table/types';

import useSchemaTitleRenderer from '@app/entityV2/dataset/profile/schema/utils/schemaTitleRenderer';
import useSchemaTypeRenderer from '@app/entityV2/dataset/profile/schema/utils/schemaTypeRenderer';
import translateFieldPath from '@app/entityV2/dataset/profile/schema/utils/translateFieldPath';
import { ExtendedSchemaFields } from '@app/entityV2/dataset/profile/schema/utils/types';
import { hasNestedSchemaRows } from '@app/entityV2/dataset/profile/schema/utils/utils';
import ExpandIcon from '@app/entityV2/shared/tabs/Dataset/Schema/components/ExpandIcon';
import SchemaFieldDrawer from '@app/entityV2/shared/tabs/Dataset/Schema/components/SchemaFieldDrawer/SchemaFieldDrawer';
import {
    MetadataStatus,
    renderMetadataCell as renderMetadataCellFor,
} from '@app/entityV2/shared/tabs/Dataset/Schema/metadataStatus';
import useKeyboardControls from '@app/entityV2/shared/tabs/Dataset/Schema/useKeyboardControls';
import useBusinessAttributeRenderer from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useBusinessAttributeRenderer';
import useDescriptionRenderer from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useDescriptionRenderer';
import useEditableSchemaFieldInfoMaps from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useEditableSchemaFieldInfoMaps';
import useExtractFieldDescriptionInfo from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useExtractFieldDescriptionInfo';
import useExtractFieldGlossaryTermsInfo from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useExtractFieldGlossaryTermsInfo';
import useExtractFieldTagsInfo from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useExtractFieldTagsInfo';
import { useGetStructuredPropColumns } from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useGetStructuredPropColumns';
import { useGetTableColumnProperties } from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useGetTableColumnProperties';
import useTagsAndTermsRenderer from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useTagsAndTermsRenderer';
import useUsageStatsRenderer from '@app/entityV2/shared/tabs/Dataset/Schema/utils/useUsageStatsRenderer';
import { useBusinessAttributesFlag } from '@app/useAppConfig';
import { useEntityData } from '@src/app/entityV2/shared/EntityContext';

import { EditableSchemaMetadata, SchemaField, SchemaMetadata, UsageQueryResult } from '@types';

const TableContainer = styled.div<{ isSearchActive: boolean; hasRowWithDepth: boolean }>`
    overflow: inherit;
    height: inherit;

    &&& tbody > tr {
        background-color: ${(props) => props.theme.colors.bg};
    }

    &&& tbody > tr.expanded-child {
        background-color: ${(props) => props.theme.colors.bgSurface};
    }

    &&& tbody > tr > td {
        height: 45px;
        padding-top: 0px;
        padding-bottom: 0px;
        background-color: inherit;
        cursor: pointer;
        overflow: visible;
        white-space: normal;
    }

    /* The name cell holds the expand icon, which draws its own depth indentation. */
    &&& tbody > tr > td[data-testid='fieldPath'] {
        padding: 0px;
        white-space: pre;
    }

    &&& tbody > tr > td[data-testid='description'] {
        overflow: hidden;
        text-overflow: ellipsis;
        white-space: nowrap;
        max-width: 400px;
    }

    &&& .selected-row * {
        .ant-typography mark {
            background-color: ${(props) => props.theme.colors.bgHighlight} !important;
        }

        .row-icon-tooltip .alchemy-floating-overlay-inner {
            background: ${(props) => props.theme.colors.bgSurface} !important;
            color: ${(props) => props.theme.colors.text} !important;
        }

        .ant-tag {
            background-color: ${(props) => props.theme.colors.bg};
        }
    }

    &&& .selected-row {
        background: ${(props) => props.theme.colors.border} !important;
    }

    &&& .level-0 td .row-icon-container .row-icon {
        ${(props) => (props.isSearchActive && props.hasRowWithDepth ? '' : `display: none;`)}
    }

    &&& .level-1 td .row-icon-container .row-icon {
        ${(props) => (props.isSearchActive && props.hasRowWithDepth ? '' : `display: none;`)}
    }

    &&& tr.expanded-row td:first-of-type {
        border-left: ${(props) =>
            props.isSearchActive ? '4px solid transparent' : `4px solid ${props.theme.colors.bgSurfaceBrand}`};
    }

    &&& .expanded-child > td {
        .depth-container {
            background: ${(props) => props.theme.colors.bgSurfaceBrand};
        }

        .depth-text {
            background: transparent;
        }
    }
`;

/**
 * Column definitions keep the `render(value, record, index)` shape the schema cell renderers
 * (and the structured-property columns) are written against; `toTableColumn` adapts them.
 */
type SchemaColumn = {
    key: string;
    title: React.ReactNode;
    dataIndex?: string;
    width?: number;
    fixed?: 'left';
    ellipsis?: boolean;
    render?: (value: any, record: ExtendedSchemaFields, index: number) => React.ReactNode;
    sorter?: (a: ExtendedSchemaFields, b: ExtendedSchemaFields) => number;
};

function toTableColumn({ render, dataIndex, width, ...column }: SchemaColumn): Column<ExtendedSchemaFields> {
    return {
        ...column,
        dataIndex,
        width: width !== undefined ? `${width}px` : undefined,
        render: render ? (record, index) => render(dataIndex ? record[dataIndex] : record, record, index) : undefined,
    };
}

/** Rows in display order: the (sorted) tree with collapsed children left out. */
function flattenExpandedRows(rows: ExtendedSchemaFields[], expandedRows: Set<string>): ExtendedSchemaFields[] {
    const visibleRows: ExtendedSchemaFields[] = [];
    const visit = (data: ExtendedSchemaFields[]) => {
        data.forEach((record) => {
            visibleRows.push(record);
            if (expandedRows.has(record.fieldPath) && record.children) visit(record.children);
        });
    };
    visit(rows);
    return visibleRows;
}

type Props = {
    rows: Array<ExtendedSchemaFields>;
    schemaMetadata: SchemaMetadata | undefined | null;
    editableSchemaMetadata?: EditableSchemaMetadata | null;
    usageStats?: UsageQueryResult | null;
    expandedRowsFromFilter?: Set<string>;
    filterText?: string;
    inputFields?: SchemaField[];
    expandedDrawerFieldPath: string | null;
    setExpandedDrawerFieldPath: (path: string | null) => void;
    openTimelineDrawer?: boolean;
    setOpenTimelineDrawer?: any;
    // Kept for callers; not used by the table itself.
    // eslint-disable-next-line react/no-unused-prop-types
    matches?: {
        path: string;
        index: number;
    }[];
    refetch?: () => void;
    visibleColumns?: string[];
    /** Phase 2 (full metadata) state; drives skeleton / unavailable rendering of metadata cells. */
    metadataStatus?: MetadataStatus;
};

const EMPTY_SET: Set<string> = new Set();
const KEYBOARD_CONTROL_DEBOUNCE_MS = 50;
const SCROLL_X = 'max-content';
const CHILDREN_FIELD = 'children';
// 45px cells plus the row border.
const ESTIMATED_ROW_HEIGHT = 46;
const VIRTUALIZED = { height: '100%', estimatedRowHeight: ESTIMATED_ROW_HEIGHT };

export default function SchemaTable({
    rows,
    schemaMetadata,
    editableSchemaMetadata,
    usageStats,
    expandedRowsFromFilter = EMPTY_SET,
    filterText = '',
    inputFields,
    expandedDrawerFieldPath,
    setExpandedDrawerFieldPath,
    openTimelineDrawer = false,
    setOpenTimelineDrawer,
    refetch,
    visibleColumns,
    metadataStatus = 'ready',
}: Props): JSX.Element {
    const { t } = useTranslation('entity.profile.schema');
    const { t: tc } = useTranslation('common.labels');
    const { urn: entityUrn, entityData } = useEntityData();
    const location = useLocation();

    // Reset expandedDrawerFieldPath when URL pathname changes (ignoring query params) to close drawer on a tab change
    useEffect(() => {
        setExpandedDrawerFieldPath(null);
    }, [location.pathname, setExpandedDrawerFieldPath]);

    const [sortState, setSortState] = useState<SortState | undefined>(undefined);

    const [isSearchActive, setIsSearchActive] = useState<boolean>(false);

    const schemaFields = schemaMetadata ? schemaMetadata.fields : inputFields;

    const fieldInfoMaps = useEditableSchemaFieldInfoMaps(editableSchemaMetadata);
    const descriptionRender = useDescriptionRenderer(editableSchemaMetadata, false, fieldInfoMaps);
    const usageStatsRenderer = useUsageStatsRenderer(usageStats, expandedDrawerFieldPath);
    const tagRenderer = useTagsAndTermsRenderer(
        editableSchemaMetadata,
        {
            showTags: true,
            showTerms: false,
        },
        filterText,
        false,
        true,
        fieldInfoMaps,
    );
    const termRenderer = useTagsAndTermsRenderer(
        editableSchemaMetadata,
        {
            showTags: false,
            showTerms: true,
        },
        filterText,
        false,
        true,
        fieldInfoMaps,
    );
    const extractFieldGlossaryTermsInfo = useExtractFieldGlossaryTermsInfo(editableSchemaMetadata, fieldInfoMaps);
    const extractFieldTagsInfo = useExtractFieldTagsInfo(editableSchemaMetadata, fieldInfoMaps);
    const extractFieldDescription = useExtractFieldDescriptionInfo(editableSchemaMetadata, fieldInfoMaps);
    const businessAttributeRenderer = useBusinessAttributeRenderer(filterText, false);
    const schemaTitleRenderer = useSchemaTitleRenderer(entityUrn, schemaMetadata, filterText);
    const schemaTypeRenderer = useSchemaTypeRenderer();
    const businessAttributesFlag = useBusinessAttributesFlag();

    const tableColumnStructuredProps = useGetTableColumnProperties(entityData?.platform?.urn);
    const structuredPropColumns = useGetStructuredPropColumns(tableColumnStructuredProps, metadataStatus);

    const fieldColumn = useMemo(
        (): SchemaColumn => ({
            fixed: 'left',
            width: 200,
            title: tc('name'),
            dataIndex: 'fieldPath',
            key: 'fieldPath',
            render: schemaTitleRenderer,
            sorter: (sourceA, sourceB) =>
                translateFieldPath(sourceA.fieldPath).localeCompare(translateFieldPath(sourceB.fieldPath)),
        }),
        [schemaTitleRenderer, tc],
    );

    const typeColumn = useMemo(
        (): SchemaColumn => ({
            width: 100,
            title: tc('type'),
            dataIndex: 'type',
            key: 'type',
            render: schemaTypeRenderer,
            sorter: (sourceA, sourceB) => sourceA.type.localeCompare(sourceB.type),
        }),
        [schemaTypeRenderer, tc],
    );

    // One shared wrapper for every Phase 2 metadata column (description/tags/terms): skeleton
    // while full metadata loads, an explicit "unavailable" marker when the full query failed
    // (a blank cell would read as "no tags"), real content otherwise.
    const renderMetadataCell = useCallback(
        (width: number, content: () => React.ReactNode): React.ReactNode =>
            renderMetadataCellFor(metadataStatus, width, content),
        [metadataStatus],
    );

    const descriptionColumn = useMemo(
        (): SchemaColumn => ({
            ellipsis: true,
            title: tc('description'),
            dataIndex: 'description',
            key: 'description',
            render: (description, record, index) =>
                renderMetadataCell(120, () => descriptionRender(description, record, index)),
            sorter: (sourceA, sourceB) =>
                (extractFieldDescription(sourceA).sanitizedDescription ? 1 : 0) -
                (extractFieldDescription(sourceB).sanitizedDescription ? 1 : 0),
        }),
        [descriptionRender, extractFieldDescription, tc, renderMetadataCell],
    );

    const tagColumn = useMemo(
        (): SchemaColumn => ({
            width: 100,
            title: tc('tags'),
            dataIndex: 'globalTags',
            key: 'tag',
            render: (tags, record) => renderMetadataCell(80, () => tagRenderer(tags, record)),
            sorter: (sourceA, sourceB) =>
                extractFieldTagsInfo(sourceA).numberOfTags - extractFieldTagsInfo(sourceB).numberOfTags,
        }),
        [tagRenderer, extractFieldTagsInfo, tc, renderMetadataCell],
    );

    const termColumn = useMemo(
        (): SchemaColumn => ({
            width: 200,
            title: t('schemaTable.glossaryTermsColumn'),
            dataIndex: 'globalTags',
            key: 'term',
            render: (tags, record) => renderMetadataCell(80, () => termRenderer(tags, record)),
            sorter: (sourceA, sourceB) =>
                extractFieldGlossaryTermsInfo(sourceA).numberOfTerms -
                extractFieldGlossaryTermsInfo(sourceB).numberOfTerms,
        }),
        [termRenderer, extractFieldGlossaryTermsInfo, t, renderMetadataCell],
    );

    const businessAttributeColumn = useMemo(
        (): SchemaColumn => ({
            width: 150,
            title: t('schemaTable.businessAttributeColumn'),
            dataIndex: 'businessAttribute',
            key: 'businessAttribute',
            render: businessAttributeRenderer,
        }),
        [businessAttributeRenderer, t],
    );

    // Function to get the count of each usageStats fieldPath
    const getCount = useCallback(
        (fieldPath: any) => {
            const data: any =
                usageStats?.aggregations?.fields &&
                usageStats?.aggregations?.fields?.find((field) => {
                    return field?.fieldName === fieldPath;
                });
            return (data && data.count) ?? 0;
        },
        [usageStats],
    );

    const usageColumn = useMemo(
        (): SchemaColumn => ({
            width: 100,
            title: t('schemaTable.statsColumn'),
            dataIndex: 'fieldPath',
            key: 'usage',
            render: usageStatsRenderer,
            sorter: (sourceA, sourceB) => getCount(sourceA.fieldPath) - getCount(sourceB.fieldPath),
        }),
        [usageStatsRenderer, getCount, t],
    );

    const allColumns = useMemo(() => {
        let columns: SchemaColumn[] = [fieldColumn, typeColumn, descriptionColumn, tagColumn, termColumn, usageColumn];

        if (businessAttributesFlag) {
            columns = [...columns, businessAttributeColumn];
        }

        if (structuredPropColumns) columns.splice(columns?.length - 1, 0, ...structuredPropColumns);
        return columns.map(toTableColumn);
    }, [
        fieldColumn,
        typeColumn,
        businessAttributeColumn,
        descriptionColumn,
        tagColumn,
        termColumn,
        usageColumn,
        structuredPropColumns,
        businessAttributesFlag,
    ]);

    const finalColumns = useMemo(() => {
        if (!visibleColumns) return allColumns;

        return allColumns.filter((column) => visibleColumns.includes(column.key));
    }, [allColumns, visibleColumns]);

    const [expandedRows, setExpandedRows] = useState<Set<string>>(new Set());

    useEffect(() => {
        if (filterText === '') {
            setIsSearchActive(false);
        } else setIsSearchActive(true);
    }, [filterText]);

    useEffect(() => {
        setExpandedRows((previousRows) => {
            const finalRowsSet = new Set();
            expandedRowsFromFilter.forEach((row) => finalRowsSet.add(row));
            previousRows.forEach((row) => finalRowsSet.add(row));
            return finalRowsSet as Set<string>;
        });
    }, [expandedRowsFromFilter]);

    const tableHandleRef = useRef<TableHandle>(null);

    useDebounce(
        () => {
            if (!expandedDrawerFieldPath) return;
            tableHandleRef.current?.scrollToRowKey(expandedDrawerFieldPath, { align: 'nearest', behavior: 'smooth' });
            // only scroll to new row on arrow key, navigate from header click or initial load
        },
        KEYBOARD_CONTROL_DEBOUNCE_MS,
        [expandedDrawerFieldPath, filterText, sortState],
    );

    const [shouldScrollToSelectedRow, setShouldScrollToSelectedRow] = useState(true);

    // scroll to expanded field on page load (once its row is displayed, i.e. its parents are expanded)
    useEffect(() => {
        if (expandedDrawerFieldPath && shouldScrollToSelectedRow) {
            if (tableHandleRef.current?.scrollToRowKey(expandedDrawerFieldPath)) {
                setShouldScrollToSelectedRow(false);
            }
        }
        /* eslint-disable-next-line react-hooks/exhaustive-deps */
    }, [expandedRows, expandedDrawerFieldPath, finalColumns]);

    // Pre-compute prefixes once per expandedRows change rather than inside the per-row callback.
    // expandedRows.forEach inside rowClassName was O(expandedRows) × O(rows) on every render.
    const expandedRowPrefixes = useMemo(() => Array.from(expandedRows).map((r) => `${r}.`), [expandedRows]);

    const rowClassName = useCallback(
        (record) => {
            let className = '';

            if (expandedDrawerFieldPath === record.fieldPath) {
                className += 'selected-row';
            }
            if (expandedRows.has(record?.fieldPath)) {
                className += ' expanded-row';
            }
            // Add different classes based on depth
            if (record?.depth < 2) className += ` level-${record?.depth}`;
            else className += ' level-n';

            const path: string = record?.fieldPath?.toString();
            if (expandedRowPrefixes.some((prefix) => path.startsWith(prefix))) {
                className += ' expanded-child';
            }

            return className;
        },
        [expandedDrawerFieldPath, expandedRows, expandedRowPrefixes],
    );

    const hasSomeRowsWithDepthGreaterThanZero = useMemo(() => hasNestedSchemaRows(rows), [rows]);

    const [schemaFieldDrawerFieldPath, setSchemaFieldDrawerFieldPath] = useState(expandedDrawerFieldPath);
    useDebounce(() => setSchemaFieldDrawerFieldPath(expandedDrawerFieldPath), KEYBOARD_CONTROL_DEBOUNCE_MS, [
        expandedDrawerFieldPath,
    ]);

    // The tree in the table's current sort order (children sorted within their parent); the
    // table re-sorts on its own when rows are rebuilt (e.g. when Phase 2 metadata lands).
    const [sortedRows, setSortedRows] = useState(rows);
    const handleSortedDataChange = useCallback((sortedData: ExtendedSchemaFields[], state: SortState) => {
        setSortedRows(sortedData);
        setSortState(state.sortColumn && state.sortOrder !== SortingState.ORIGINAL ? state : undefined);
    }, []);

    const displayedRows = useMemo(
        () => flattenExpandedRows(sortState ? sortedRows : rows, expandedRows),
        [sortState, sortedRows, rows, expandedRows],
    );

    // useKeyboardControls scrolls through this when selection wraps around; it only ever asks
    // for the first row (scrollToIndex(0)) or the last one (scrollTo(-1)).
    const keyboardScroller = useMemo(
        () => ({
            scrollToIndex: (index: number) => tableHandleRef.current?.scrollToIndex(index),
            scrollTo: () => tableHandleRef.current?.scrollToIndex(Number.MAX_SAFE_INTEGER),
        }),
        [],
    );

    const { selectPreviousField, selectNextField } = useKeyboardControls(
        displayedRows,
        expandedDrawerFieldPath,
        setExpandedDrawerFieldPath,
        expandedRows,
        setExpandedRows,
        keyboardScroller,
    );

    const expandedRowKeys = useMemo(() => Array.from(expandedRows), [expandedRows]);

    return (
        <>
            <TableContainer
                isSearchActive={isSearchActive}
                hasRowWithDepth={hasSomeRowsWithDepthGreaterThanZero}
                data-testid="schema-table-container"
            >
                <Table<ExtendedSchemaFields>
                    data-testid="schema-table"
                    tableRef={tableHandleRef}
                    virtualized={VIRTUALIZED}
                    isBorderless
                    scrollX={SCROLL_X}
                    rowClassName={rowClassName}
                    columns={finalColumns}
                    data={rows}
                    rowKey="fieldPath"
                    onSortedDataChange={handleSortedDataChange}
                    focusedRowKey={null}
                    expandable={{
                        childrenColumnName: CHILDREN_FIELD,
                        expandedRowKeys,
                        expandIcon: ({ record, expanded, expandable, onExpand }) => (
                            <ExpandIcon
                                record={record}
                                expanded={expanded}
                                expandable={expandable}
                                onExpand={onExpand}
                            />
                        ),
                        onExpand: (expanded, record) => {
                            if (expanded) {
                                setExpandedRows((previousRows) => new Set(previousRows.add(record.fieldPath)));
                            } else {
                                setExpandedRows((previousRows) => {
                                    previousRows.delete(record.fieldPath);
                                    return new Set(previousRows);
                                });
                            }
                        },
                        indentSize: 0,
                    }}
                    onRowClick={(record) => {
                        // shouldScrollToSelectedRow is meant for scrolling on page load, scrolling
                        // on select for certain screen sizes causes weird UI bug
                        setShouldScrollToSelectedRow(false);
                        setExpandedDrawerFieldPath(
                            expandedDrawerFieldPath === record.fieldPath ? null : record.fieldPath,
                        );
                    }}
                    rowProps={(record) => ({
                        id: `column-${record.fieldPath}`,
                        'data-testid': `schema-field-${record.fieldPath}`,
                        'data-row-key': record.fieldPath,
                    })}
                />
            </TableContainer>
            {!!schemaFields && (
                <SchemaFieldDrawer
                    schemaFields={schemaFields}
                    expandedDrawerFieldPath={schemaFieldDrawerFieldPath}
                    editableSchemaMetadata={editableSchemaMetadata}
                    setExpandedDrawerFieldPath={setExpandedDrawerFieldPath}
                    openTimelineDrawer={openTimelineDrawer}
                    setOpenTimelineDrawer={setOpenTimelineDrawer}
                    selectPreviousField={selectPreviousField}
                    selectNextField={selectNextField}
                    usageStats={usageStats}
                    displayedRows={displayedRows}
                    refetch={refetch}
                />
            )}
        </>
    );
}
