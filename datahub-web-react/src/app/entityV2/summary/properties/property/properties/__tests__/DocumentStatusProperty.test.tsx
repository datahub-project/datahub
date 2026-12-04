import { render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import EntityContext from '@app/entityV2/shared/EntityContext';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import DocumentStatusProperty from '@app/entityV2/summary/properties/property/properties/DocumentStatusProperty';
import CustomThemeProvider from '@src/CustomThemeProvider';

import { DocumentState, EntityType, SummaryElementType } from '@types';

vi.mock('@app/document/hooks/useDocumentPermissions', () => ({
    useDocumentPermissions: () => ({ canEditState: false }),
}));

vi.mock('@app/document/hooks/useUpdateDocument', () => ({
    useUpdateDocument: () => ({ updateStatus: vi.fn() }),
}));

vi.mock('@app/homeV3/context/PageTemplateContext', () => ({
    usePageTemplateContext: () => ({ isTemplateEditable: false }),
}));

vi.mock('@app/entityV2/summary/properties/menuProperty/usePropertyMenuItems', () => ({
    default: () => [],
}));

const PROP = { type: SummaryElementType.DocumentStatus, name: 'Status' };

const renderProp = (entityData: object) =>
    render(
        <CustomThemeProvider>
            <EntityContext.Provider
                value={{
                    urn: 'urn:li:document:test',
                    entityType: EntityType.Document,
                    entityData: entityData as GenericEntityProperties,
                    loading: false,
                    baseEntity: entityData as GenericEntityProperties,
                    dataNotCombinedWithSiblings: undefined,
                    routeToTab: () => {},
                    refetch: async () => ({}),
                    lineage: undefined,
                }}
            >
                <DocumentStatusProperty property={PROP} position={0} />
            </EntityContext.Provider>
        </CustomThemeProvider>,
    );

const published = { info: { status: { state: DocumentState.Published } } };

describe('DocumentStatusProperty', () => {
    it('shows the OKF status as written beside the native state', () => {
        renderProp({ ...published, okfProperties: { raw: '---\n', status: 'deprecated' } });

        expect(screen.getByText('Published')).toBeInTheDocument();
        expect(screen.getByTestId('okf-status-pill')).toHaveTextContent('deprecated');
    });

    it('shows only the native state for documents without OKF frontmatter', () => {
        renderProp(published);
        expect(screen.getByText('Published')).toBeInTheDocument();
        expect(screen.queryByTestId('okf-status-pill')).not.toBeInTheDocument();
    });

    it('shows the OKF default "stable" when an OKF document declares no status', () => {
        renderProp({ ...published, okfProperties: { raw: '---\n', status: null } });
        expect(screen.getByTestId('okf-status-pill')).toHaveTextContent('stable');
    });

    it('shows a status OKF does not define as written', () => {
        renderProp({ ...published, okfProperties: { raw: '---\n', status: 'experimental' } });
        expect(screen.getByTestId('okf-status-pill')).toHaveTextContent('experimental');
    });

    it('ignores a status left on an aspect that no longer has OKF frontmatter', () => {
        renderProp({ ...published, okfProperties: { raw: null, status: 'draft' } });
        expect(screen.queryByTestId('okf-status-pill')).not.toBeInTheDocument();
    });
});
