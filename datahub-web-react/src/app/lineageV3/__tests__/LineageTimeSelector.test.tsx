import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import LineageTimeSelector from '@app/lineageV3/LineageTimeSelector';
import dayjs from '@utils/dayjs';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

describe('LineageTimeSelector', () => {
    it('clears a selected start date back to all time', async () => {
        const onChange = vi.fn();
        render(
            <MockedProvider>
                <TestPageContainer>
                    <LineageTimeSelector onChange={onChange} startTimeMillis={dayjs().subtract(7, 'days').valueOf()} />
                </TestPageContainer>
            </MockedProvider>,
        );

        expect(screen.getByText('Last 7 days')).toBeInTheDocument();

        await userEvent.click(screen.getByTestId('lineage-time-selector-clear'));

        expect(onChange).toHaveBeenCalledWith(null, null);
        expect(screen.getByText('All Time')).toBeInTheDocument();
        expect(screen.queryByTestId('lineage-time-selector-clear')).not.toBeInTheDocument();
    });

    it('does not show the clear button when no time range is set', () => {
        render(
            <MockedProvider>
                <TestPageContainer>
                    <LineageTimeSelector onChange={vi.fn()} />
                </TestPageContainer>
            </MockedProvider>,
        );

        expect(screen.getByText('All Time')).toBeInTheDocument();
        expect(screen.queryByTestId('lineage-time-selector-clear')).not.toBeInTheDocument();
    });
});
