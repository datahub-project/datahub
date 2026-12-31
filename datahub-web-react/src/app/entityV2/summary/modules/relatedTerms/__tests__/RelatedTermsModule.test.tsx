import { render, screen } from '@testing-library/react';
import React from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';

import RelatedTermsModule from '@app/entityV2/summary/modules/relatedTerms/RelatedTermsModule';
import { ModuleProps } from '@app/homeV3/module/types';

const TERM = 'urn:li:glossaryTerm:phone';

const { queryState } = vi.hoisted(() => ({ queryState: { failed: false } }));

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: () => ({ urn: TERM, entityType: 'GLOSSARY_TERM' }),
}));

vi.mock('@app/homeV3/module/context/ModuleContext', () => ({
    useModuleContext: () => ({ isReloading: false, onReloadingFinished: vi.fn() }),
}));

vi.mock('@app/useEntityRegistry', () => ({
    useEntityRegistry: () => ({ getEntityUrl: () => '/term' }),
}));

vi.mock('react-router', () => ({ useHistory: () => ({ push: vi.fn() }) }));

vi.mock('@app/homeV3/module/components/LargeModule', () => ({
    default: ({ children, loading }: { children: React.ReactNode; loading?: boolean }) => (
        <div>{loading ? 'loading' : children}</div>
    ),
}));

vi.mock('@app/homeV3/module/components/EmptyContent', () => ({
    default: ({ title }: { title: string }) => <div>{title}</div>,
}));

vi.mock('@app/homeV3/module/components/EntityItem', () => ({
    default: ({
        entity,
        customDetailsRenderer,
    }: {
        entity: { urn: string };
        customDetailsRenderer: () => React.ReactNode;
    }) => <div data-testid={`item-${entity.urn}`}>{customDetailsRenderer()}</div>,
}));

vi.mock('@app/ontologyGraph/RelationshipTypePill', () => ({
    default: ({ label }: { label: string }) => <span>{label}</span>,
}));

vi.mock('@graphql/glossary.generated', () => ({
    useGetTermRelationshipPagesQuery: () => ({
        loading: false,
        refetch: vi.fn(),
        error: queryState.failed ? new Error('timeout') : undefined,
        data: queryState.failed
            ? undefined
            : {
                  glossaryTerm: {
                      urn: TERM,
                      translatesTo: {
                          total: 1,
                          relationships: [{ entity: { urn: 'urn:li:glossaryTerm:telefon', type: 'GLOSSARY_TERM' } }],
                      },
                      translatedFrom: {
                          total: 1,
                          relationships: [{ entity: { urn: 'urn:li:glossaryTerm:telefono', type: 'GLOSSARY_TERM' } }],
                      },
                  },
              },
    }),
}));

describe('RelatedTermsModule', () => {
    beforeEach(() => {
        queryState.failed = false;
    });

    it('stops loading and says so when the relationships cannot be read', () => {
        queryState.failed = true;
        render(<RelatedTermsModule {...({} as ModuleProps)} />);

        expect(screen.getByTestId('related-terms-module-error')).toBeInTheDocument();
        expect(screen.queryByText('loading')).not.toBeInTheDocument();
    });

    it('lists relationships, labeled by direction', () => {
        render(<RelatedTermsModule {...({} as ModuleProps)} />);

        expect(screen.getByTestId('item-urn:li:glossaryTerm:telefon')).toHaveTextContent('Translates to');
        expect(screen.getByTestId('item-urn:li:glossaryTerm:telefono')).toHaveTextContent('Translated from');
    });
});
