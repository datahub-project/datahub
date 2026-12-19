import { MockedProvider } from '@apollo/client/testing';
import { fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it } from 'vitest';

import OkfStatusPill from '@app/entityV2/document/okf/OkfStatusPill';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

const renderPill = (status?: string | null) =>
    render(
        <MockedProvider mocks={[]}>
            <TestPageContainer>
                <OkfStatusPill status={status} />
            </TestPageContainer>
        </MockedProvider>,
    );

describe('OkfStatusPill', () => {
    it('shows a known status and explains it on hover', async () => {
        renderPill('draft');
        expect(screen.getByTestId('okf-status-pill')).toHaveTextContent('Draft');
        fireEvent.mouseEnter(screen.getByTestId('okf-status-pill'));
        expect(
            await screen.findByText(/OKF status from the document's source: still being written/),
        ).toBeInTheDocument();
    });

    it('shows the OKF default when no status is declared, saying it is the default', async () => {
        renderPill(null);
        expect(screen.getByTestId('okf-status-pill')).toHaveTextContent('Stable');
        fireEvent.mouseEnter(screen.getByTestId('okf-status-pill'));
        expect(await screen.findByText(/declares none, so the OKF default applies/)).toBeInTheDocument();
    });

    it('shows a status OKF does not define as written', async () => {
        renderPill('review-needed');
        expect(screen.getByTestId('okf-status-pill')).toHaveTextContent(/^review-needed$/);
        fireEvent.mouseEnter(screen.getByTestId('okf-status-pill'));
        expect(await screen.findByText(/OKF status from the document's source: review-needed/)).toBeInTheDocument();
    });
});
