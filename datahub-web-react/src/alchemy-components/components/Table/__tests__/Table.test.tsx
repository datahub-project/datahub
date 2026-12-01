import { fireEvent, render, screen, within } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it, vi } from 'vitest';

import { Table } from '@components/components/Table/Table';
import { Column, SortingState, TableProps } from '@components/components/Table/types';

import themeV2 from '@conf/theme/themeV2';

type Row = { id: string; name: string; children?: Row[] };

const TREE: Row[] = [
    {
        id: 'b',
        name: 'beta',
        children: [
            { id: 'b.2', name: 'beta-2' },
            { id: 'b.1', name: 'beta-1' },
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

describe('Table default sort', () => {
    it('applies the default sort, children sorted within their parent, and lets the header change it', () => {
        renderTable({
            defaultSortColumn: 'name',
            defaultSortOrder: SortingState.ASCENDING,
            treeData: { getChildren: (row) => row.children, defaultExpandedRowKeys: ['b'] },
        });
        expect(visibleNames()).toEqual(['alpha', 'beta', 'beta-1', 'beta-2']);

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

    it('lets the table grow wider than its container with scrollX', () => {
        renderTable({ scrollX: '1200px' });
        const table = screen.getByRole('table');
        expect(getComputedStyle(table).width).toBe('1200px');
        expect(getComputedStyle(table.parentElement as Element).overflowX).toBe('auto');
    });

    it('truncates ellipsis columns while keeping their text', () => {
        renderTable({ columns: [{ ...COLUMNS[0], ellipsis: true }] });
        const [cell] = screen.getAllByTestId('name');
        expect(cell.textContent).toBe('beta');
        expect(getComputedStyle(cell.firstElementChild as Element).textOverflow).toBe('ellipsis');
    });
});
