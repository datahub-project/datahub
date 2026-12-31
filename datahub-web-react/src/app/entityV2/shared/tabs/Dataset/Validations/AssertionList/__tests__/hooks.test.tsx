import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import { useAssertionsTableColumns } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionList/hooks';
import { AssertionListTableRow } from '@app/entityV2/shared/tabs/Dataset/Validations/AssertionList/types';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { AssertionInfo, AssertionType } from '@types';

// The list's action column transitively imports the assertion builder, whose CronBuilder loads
// react-js-cron's stylesheet. Its `:has(> ...)` selector crashes jsdom's nwsapi.
vi.mock('@components/components/CronBuilder', () => ({ CronBuilder: () => null }));

const buildRow = (info: Partial<AssertionInfo>): AssertionListTableRow =>
    ({
        urn: 'urn:li:assertion:1',
        type: info.type,
        assertion: { urn: 'urn:li:assertion:1', info },
    }) as unknown as AssertionListTableRow;

function TypeCell({ row }: { row: AssertionListTableRow }) {
    const columns = useAssertionsTableColumns({
        contract: undefined,
        refetch: () => {},
    });
    const typeColumn = columns.find((column) => column.key === 'type');
    return <div data-testid="cell">{typeColumn?.render?.(row, 0)}</div>;
}

const renderTypeCell = (info: Partial<AssertionInfo>) =>
    render(
        <MockedProvider>
            <TestPageContainer>
                <TypeCell row={buildRow(info)} />
            </TestPageContainer>
        </MockedProvider>,
    );

describe('assertion list type column', () => {
    it('shows the custom type under Custom', () => {
        renderTypeCell({
            type: AssertionType.Custom,
            customAssertion: { type: 'My Custom Category' } as AssertionInfo['customAssertion'],
        });
        expect(screen.getByText('Custom')).toBeInTheDocument();
        expect(screen.getByText('My Custom Category')).toBeInTheDocument();
    });

    it('shows only Custom when the custom assertion has no custom type', () => {
        renderTypeCell({ type: AssertionType.Custom });
        expect(screen.getByTestId('cell')).toHaveTextContent(/^Custom$/);
    });

    it('leaves native types on one line', () => {
        renderTypeCell({ type: AssertionType.Volume });
        expect(screen.getByTestId('cell')).toHaveTextContent(/^Volume$/);
    });
});
