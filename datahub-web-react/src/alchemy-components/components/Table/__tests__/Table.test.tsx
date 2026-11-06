import { act, fireEvent, render, screen, within } from '@testing-library/react';
import React, { createRef } from 'react';
import { ThemeProvider } from 'styled-components';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { Table } from '@components/components/Table/Table';
import { Column, SortingState, TableHandle, TableProps } from '@components/components/Table/types';
import { VIRTUAL_ROW_KEY_ATTRIBUTE } from '@components/components/Table/useVirtualRows';

import themeV2 from '@conf/theme/themeV2';

type Row = { id: string; name: string; children?: Row[] };

const TREE: Row[] = [
    {
        id: 'b',
        name: 'beta',
        children: [
            { id: 'b.2', name: 'beta-2' },
            { id: 'b.1', name: 'beta-1', children: [{ id: 'b.1.x', name: 'beta-1-x' }] },
        ],
    },
    { id: 'a', name: 'alpha' },
];

const COLUMNS: Column<Row>[] = [
    { key: 'name', title: 'Name', dataIndex: 'name', sorter: (x, y) => x.name.localeCompare(y.name) },
];

function renderTable(props: Partial<TableProps<Row>> = {}) {
    return render(
        <ThemeProvider theme={themeV2}>
            <Table<Row> columns={COLUMNS} data={TREE} rowKey="id" {...props} />
        </ThemeProvider>,
    );
}

const visibleNames = () => screen.getAllByTestId('name').map((cell) => cell.textContent);

describe('Table tree data', () => {
    it('ignores children unless childrenColumnName is set', () => {
        renderTable();
        expect(visibleNames()).toEqual(['beta', 'alpha']);
        expect(screen.queryByTestId('table-row-expand-icon')).toBeNull();
    });

    it('expands and collapses nested rows with the expand icon', () => {
        const onExpand = vi.fn();
        const onRowClick = vi.fn();
        renderTable({ expandable: { childrenColumnName: 'children', onExpand }, onRowClick });

        expect(visibleNames()).toEqual(['beta', 'alpha']);
        fireEvent.click(screen.getByTestId('table-row-expand-icon'));
        expect(visibleNames()).toEqual(['beta', 'beta-2', 'beta-1', 'alpha']);
        expect(onExpand).toHaveBeenLastCalledWith(true, TREE[0]);
        expect(onRowClick).not.toHaveBeenCalled();

        fireEvent.click(screen.getAllByTestId('table-row-expand-icon')[0]);
        expect(visibleNames()).toEqual(['beta', 'alpha']);
        expect(onExpand).toHaveBeenLastCalledWith(false, TREE[0]);
    });

    it('honors defaultExpandedRowKeys and defaultExpandAllRows', () => {
        const { unmount } = renderTable({
            expandable: { childrenColumnName: 'children', defaultExpandedRowKeys: ['b'] },
        });
        expect(visibleNames()).toEqual(['beta', 'beta-2', 'beta-1', 'alpha']);
        unmount();

        renderTable({ expandable: { childrenColumnName: 'children', defaultExpandAllRows: true } });
        expect(visibleNames()).toEqual(['beta', 'beta-2', 'beta-1', 'beta-1-x', 'alpha']);
    });

    it('follows controlled expandedRowKeys', () => {
        const onExpand = vi.fn();
        const { rerender } = renderTable({
            expandable: { childrenColumnName: 'children', expandedRowKeys: [], onExpand },
        });
        fireEvent.click(screen.getByTestId('table-row-expand-icon'));
        expect(onExpand).toHaveBeenCalledWith(true, TREE[0]);
        expect(visibleNames()).toEqual(['beta', 'alpha']);

        rerender(
            <ThemeProvider theme={themeV2}>
                <Table<Row>
                    columns={COLUMNS}
                    data={TREE}
                    rowKey="id"
                    expandable={{ childrenColumnName: 'children', expandedRowKeys: ['b', 'b.1'], onExpand }}
                />
            </ThemeProvider>,
        );
        expect(visibleNames()).toEqual(['beta', 'beta-2', 'beta-1', 'beta-1-x', 'alpha']);
    });

    it('renders a custom expand icon with depth', () => {
        renderTable({
            expandable: {
                childrenColumnName: 'children',
                defaultExpandAllRows: true,
                expandIcon: ({ record, depth, expandable }) => (
                    <span data-testid={`icon-${record.id}`}>{`${depth}-${expandable}`}</span>
                ),
            },
        });
        expect(screen.getByTestId('icon-b').textContent).toBe('0-true');
        expect(screen.getByTestId('icon-b.1.x').textContent).toBe('2-false');
    });
});

describe('Table sorting', () => {
    it('applies the default sort and sorts children within their parent', () => {
        const onSortedDataChange = vi.fn();
        renderTable({
            defaultSortColumn: 'name',
            defaultSortOrder: SortingState.ASCENDING,
            onSortedDataChange,
            expandable: { childrenColumnName: 'children', defaultExpandedRowKeys: ['b'] },
        });
        expect(visibleNames()).toEqual(['alpha', 'beta', 'beta-1', 'beta-2']);
        const [sortedData, sortState] = onSortedDataChange.mock.lastCall ?? [];
        expect(sortedData.map((row: Row) => row.id)).toEqual(['a', 'b']);
        expect(sortedData[1].children.map((row: Row) => row.id)).toEqual(['b.1', 'b.2']);
        expect(sortState).toEqual({ sortColumn: 'name', sortOrder: SortingState.ASCENDING });
    });

    it('keeps expansion keyed by rowKey when the sort changes', () => {
        renderTable({ expandable: { childrenColumnName: 'children', defaultExpandedRowKeys: ['b'] } });
        fireEvent.click(screen.getByTestId('sort-name'));
        fireEvent.click(screen.getByTestId('sort-name'));
        expect(visibleNames()).toEqual(['beta', 'beta-2', 'beta-1', 'alpha']);
    });
});

describe('Table rows, columns and empty state', () => {
    it('renders the empty state when there are no rows', () => {
        renderTable({ data: [], emptyState: <span>Nothing here</span> });
        expect(screen.getByText('Nothing here')).toBeInTheDocument();
    });

    it('applies rowProps attributes and merges className with rowClassName', () => {
        const onClick = vi.fn();
        renderTable({
            rowClassName: () => 'from-row-class',
            rowProps: (record) => ({ id: `row-${record.id}`, 'data-kind': 'field', className: 'extra', onClick }),
        });
        const row = document.getElementById('row-a');
        expect(row).toHaveAttribute('data-kind', 'field');
        expect(row).toHaveClass('from-row-class', 'extra');
        fireEvent.click(within(row as HTMLElement).getByText('alpha'));
        expect(onClick).toHaveBeenCalledTimes(1);
    });

    it('pins fixed columns to the left', () => {
        renderTable({
            scrollX: 'max-content',
            columns: [
                { ...COLUMNS[0], fixed: 'left', width: '200px' },
                { key: 'id', title: 'ID', dataIndex: 'id', fixed: 'left', width: '80px' },
            ],
        });
        const [nameCell] = screen.getAllByTestId('name');
        const [idCell] = screen.getAllByTestId('id');
        expect(getComputedStyle(nameCell).position).toBe('sticky');
        expect(getComputedStyle(nameCell).left).toBe('0px');
        expect(getComputedStyle(idCell).left).toBe('calc(200px)');
    });

    it('truncates ellipsis columns while keeping their text', () => {
        renderTable({ columns: [{ ...COLUMNS[0], ellipsis: true }] });
        const [cell] = screen.getAllByTestId('name');
        expect(cell.textContent).toBe('beta');
        expect(getComputedStyle(cell.firstElementChild as Element).textOverflow).toBe('ellipsis');
    });
});

describe('Table virtualization', () => {
    const ROW_HEIGHT = 30;
    const VIEWPORT_HEIGHT = 300;
    const LONG_LIST: Row[] = Array.from({ length: 1000 }, (_, i) => ({ id: `r${i}`, name: `row-${i}` }));
    // jsdom has no layout: give body rows a height (per row key) and the scroll container a viewport.
    let rowHeights: Record<string, number> = {};

    beforeEach(() => {
        rowHeights = {};
        vi.spyOn(Element.prototype, 'clientHeight', 'get').mockReturnValue(VIEWPORT_HEIGHT);
        vi.spyOn(Element.prototype, 'getBoundingClientRect').mockImplementation(function getRect(this: Element) {
            const key = this.getAttribute(VIRTUAL_ROW_KEY_ATTRIBUTE);
            const height = key === null ? 0 : (rowHeights[key] ?? ROW_HEIGHT);
            return { height, width: 0, top: 0, left: 0, bottom: height, right: 0, x: 0, y: 0, toJSON: () => ({}) };
        });
    });

    afterEach(() => {
        vi.restoreAllMocks();
    });

    function renderVirtualized(props: Partial<TableProps<Row>> = {}) {
        const tableRef = createRef<TableHandle>();
        const result = renderTable({
            data: LONG_LIST,
            virtualized: { height: VIEWPORT_HEIGHT, estimatedRowHeight: ROW_HEIGHT, overscan: 2 },
            tableRef,
            ...props,
        });
        const container = result.container.querySelector('table')?.parentElement as HTMLElement;
        let scrollTop = 0;
        Object.defineProperty(container, 'scrollTop', {
            configurable: true,
            get: () => scrollTop,
            set: (value: number) => {
                scrollTop = value;
            },
        });
        return { ...result, tableRef, container };
    }

    it('renders only a window of rows for a long list', () => {
        renderVirtualized();
        const names = visibleNames();
        expect(names[0]).toBe('row-0');
        expect(names.length).toBeLessThan(20);
        expect(screen.queryByText('row-999')).toBeNull();
        expect(screen.getByTestId('table-virtual-spacer')).toBeInTheDocument();
    });

    it('renders later rows when scrolled', () => {
        const { container } = renderVirtualized();
        container.scrollTop = 100 * ROW_HEIGHT;
        fireEvent.scroll(container);
        expect(screen.getByText('row-100')).toBeInTheDocument();
        expect(screen.queryByText('row-0')).toBeNull();
    });

    it('scrollToIndex brings a row into view, using measured row heights', () => {
        rowHeights = { r1: 90 };
        const { tableRef, container } = renderVirtualized();
        act(() => tableRef.current?.scrollToIndex(5));
        // Row 1 was rendered and measured at 90px; the rows before index 5 add up to 4 * 30 + 90.
        expect(container.scrollTop).toBe(4 * ROW_HEIGHT + 90);

        act(() => tableRef.current?.scrollToIndex(500));
        expect(screen.getByText('row-500')).toBeInTheDocument();
        expect(screen.queryByText('row-0')).toBeNull();
        expect(container.scrollTop).toBe(499 * ROW_HEIGHT + 90);
    });

    it('expands tree rows and scrolls to a nested row by key', () => {
        const tree: Row[] = LONG_LIST.map((row) =>
            row.id === 'r600' ? { ...row, children: [{ id: 'r600.child', name: 'row-600-child' }] } : row,
        );
        const { tableRef } = renderVirtualized({ data: tree, expandable: { childrenColumnName: 'children' } });
        expect(tableRef.current?.scrollToRowKey('r600.child')).toBe(false);

        act(() => {
            tableRef.current?.scrollToRowKey('r600');
        });
        fireEvent.click(screen.getByTestId('table-row-expand-icon'));
        expect(screen.getByText('row-600-child')).toBeInTheDocument();

        act(() => {
            expect(tableRef.current?.scrollToRowKey('r600.child', { align: 'nearest' })).toBe(true);
        });
        expect(screen.getByText('row-600-child')).toBeInTheDocument();
    });

    it('renders every row when not virtualized', () => {
        renderTable({ data: LONG_LIST.slice(0, 50) });
        expect(visibleNames()).toHaveLength(50);
        expect(screen.queryByTestId('table-virtual-spacer')).toBeNull();
    });
});
