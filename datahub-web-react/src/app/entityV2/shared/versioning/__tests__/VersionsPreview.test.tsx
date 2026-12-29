import { MockedProvider } from '@apollo/client/testing';
import { render, screen } from '@testing-library/react';
import React from 'react';

import { EntityContext } from '@app/entityV2/shared/EntityContext';
import VersionsPreview from '@app/entityV2/shared/versioning/VersionsPreview';
import TestPageContainer from '@utils/test-utils/TestPageContainer';

import { EntityType } from '@types';

const URN = 'urn:li:dataset:(urn:li:dataPlatform:mysql,my_db.my_schema.events,PROD)';

function version(urn: string, tag: string, isLatest: boolean) {
    return {
        entity: {
            urn,
            type: EntityType.Dataset,
            versionProperties: { isLatest, isHead: false, isSnapshot: false, version: { versionTag: tag } },
        },
    };
}

// An ordinary linked-version set (no HEAD, snapshots off) must render exactly as before snapshots existed.
describe('VersionsPreview with an ordinary version set', () => {
    it('shows the stored tags and the plain Latest marker', () => {
        const versionSet = {
            urn: 'urn:li:versionSet:(abc,dataset)',
            versionsSearch: {
                count: 2,
                total: 2,
                searchResults: [version(`${URN}1`, 'v2', true), version(`${URN}2`, 'v1', false)],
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

        expect(screen.getByText('v2')).toBeInTheDocument();
        expect(screen.getByText('v1')).toBeInTheDocument();
        expect(screen.getByText('Latest')).toBeInTheDocument();
        expect(screen.queryByText('Latest version')).not.toBeInTheDocument();
        expect(screen.queryByText('Live')).not.toBeInTheDocument();
    });
});
