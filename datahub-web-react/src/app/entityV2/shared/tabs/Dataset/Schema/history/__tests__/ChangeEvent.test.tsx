import { render, screen } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it } from 'vitest';

import ChangeEventComponent from '@app/entityV2/shared/tabs/Dataset/Schema/history/ChangeEvent';

import { ChangeCategoryType, ChangeEvent, ChangeOperationType } from '@types';

const renderAddedDescription = (description: string, inheritedPreviousDescription?: string) =>
    render(
        <ThemeProvider theme={{ colors: {} } as any}>
            <ChangeEventComponent
                changeEvent={
                    {
                        category: ChangeCategoryType.Documentation,
                        operation: ChangeOperationType.Add,
                        parameters: [{ key: 'description', value: description }],
                    } as ChangeEvent
                }
                inheritedPreviousDescription={inheritedPreviousDescription}
            />
        </ThemeProvider>,
    );

describe('ChangeEventComponent', () => {
    it('shows a row for an added description', () => {
        renderAddedDescription('Some text');
        expect(screen.getByTestId('change-event-row')).toBeInTheDocument();
    });

    it('shows no row when an entity is created with an empty description', () => {
        renderAddedDescription('');
        expect(screen.queryByTestId('change-event-row')).not.toBeInTheDocument();
    });

    it('shows a row when an empty description replaces the one of a prior version', () => {
        renderAddedDescription('', 'Text of the prior version');
        expect(screen.getByTestId('change-event-row')).toBeInTheDocument();
    });
});
