import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';

import { EntityContext } from '@app/entityV2/shared/EntityContext';
import VersionsPreview from '@app/entityV2/shared/versioning/VersionsPreview';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

const URN = 'urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.events,PROD)';

function version(urn: string, tag: string, flags: { isLatest?: boolean; isHead?: boolean; isSnapshot?: boolean }) {
    return {
        urn,
        type: EntityType.Dataset,
        versionProperties: {
            isLatest: false,
            isHead: false,
            isSnapshot: false,
            version: { versionTag: tag },
            ...flags,
        },
    };
}

function renderPreview(versions: ReturnType<typeof version>[], head: ReturnType<typeof version> | null = null) {
    const versionSet = {
        urn: 'urn:li:versionSet:(abc,dataset)',
        head,
        versionsSearch: {
            count: versions.length,
            total: versions.length,
            searchResults: versions.map((entity) => ({ entity })),
        },
    };
    render(
        <MockedProvider mocks={[]}>
            <TestPageContainer>
                <EntityContext.Provider
                    value={
                        {
                            urn: URN,
                            entityType: EntityType.Dataset,
                            entityData: null,
                            dataNotCombinedWithSiblings: null,
                            setDrawer: vi.fn(),
                        } as never
                    }
                >
                    <VersionsPreview versionSet={versionSet as never} />
                </EntityContext.Provider>
            </TestPageContainer>
        </MockedProvider>,
    );
}

describe('VersionsPreview', () => {
    // An ordinary linked-version set (no HEAD, snapshots off) must render exactly as before snapshots existed.
    it('shows the stored tags and the plain Latest marker for an ordinary version set', () => {
        renderPreview([version(`${URN}1`, 'v2', { isLatest: true }), version(`${URN}2`, 'v1', {})]);

        expect(screen.getAllByTestId('version-pill').map((pill) => pill.textContent)).toEqual(['v2', 'v1']);
        expect(screen.getByText('Latest')).toBeInTheDocument();
        expect(screen.queryByText('Latest version')).not.toBeInTheDocument();
    });

    it('lists the live version of a snapshot set first, once', () => {
        const live = version(URN, 'HEAD', { isHead: true });

        renderPreview([version(`${URN}2`, '2', { isLatest: true, isSnapshot: true }), live], live);

        expect(screen.getAllByTestId('version-pill').map((pill) => pill.textContent)).toEqual(['Live', '2']);
    });
});
