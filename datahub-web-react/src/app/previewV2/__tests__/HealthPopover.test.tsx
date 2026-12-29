import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';

import HealthPopover from '@app/previewV2/HealthPopover';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { HealthStatus, HealthStatusType } from '@types';

const LABEL = 'As of this version';

function renderPopover(isSnapshot?: boolean) {
    const health = [{ type: HealthStatusType.Assertions, status: HealthStatus.Pass }];
    render(
        <MockedProvider mocks={[]}>
            <TestPageContainer>
                <HealthPopover health={health} baseUrl="/dataset/x" isSnapshot={isSnapshot} />
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('HealthPopover', () => {
    it("says that a snapshot's health is as of its version", () => {
        renderPopover(true);

        expect(screen.getByText(LABEL)).toBeInTheDocument();
    });

    it('has no such label on a live entity', () => {
        renderPopover();

        expect(screen.queryByText(LABEL)).not.toBeInTheDocument();
    });
});
