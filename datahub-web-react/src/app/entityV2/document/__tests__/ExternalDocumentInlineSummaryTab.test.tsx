import { render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import ExternalDocumentInlineSummaryTab from '@app/entityV2/document/ExternalDocumentInlineSummaryTab';
import EntityContext from '@app/entityV2/shared/EntityContext';
import { GenericEntityProperties } from '@app/entityV2/shared/types';

import { EntityType } from '@types';

// Stand-ins that expose what the tab hands to the card and to the About section.
vi.mock('@app/entityV2/document/okf/LazyOkfFrontmatterCard', () => ({
    default: ({ hideDescription }: { hideDescription?: boolean }) => (
        <div data-testid="card">{hideDescription ? 'card-without-description' : 'card-with-description'}</div>
    ),
}));

vi.mock('@app/entityV2/document/preview/ExternalDocumentInlineContentSection', () => ({
    ExternalDocumentInlineContentSection: () => null,
}));

vi.mock('@app/entityV2/summary/SummaryTab', () => ({
    default: ({ properties }: { properties?: { preContent?: React.ReactNode; fallbackDescription?: object } }) => (
        <>
            {properties?.preContent}
            <div data-testid="about-fallback">{JSON.stringify(properties?.fallbackDescription ?? null)}</div>
        </>
    ),
}));

const OKF = { raw: '---\n', description: 'How MAU is defined.' };

const renderTab = (entityData: object) =>
    render(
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
            <ExternalDocumentInlineSummaryTab />
        </EntityContext.Provider>,
    );

describe('ExternalDocumentInlineSummaryTab', () => {
    it('moves the OKF description from the card to About while there is no DataHub description', () => {
        renderTab({ okfProperties: OKF });
        expect(screen.getByTestId('about-fallback')).toHaveTextContent('How MAU is defined.');
        expect(screen.getByTestId('card')).toHaveTextContent('card-without-description');
    });

    it('keeps the OKF description in the card when a DataHub description exists', () => {
        renderTab({ okfProperties: OKF, editableProperties: { description: 'Written in DataHub' } });
        expect(screen.getByTestId('card')).toHaveTextContent('card-with-description');
    });

    it('passes no fallback for documents without OKF frontmatter', () => {
        renderTab({ okfProperties: { raw: null, description: 'Left over' } });
        expect(screen.getByTestId('about-fallback')).toHaveTextContent('null');
    });
});
