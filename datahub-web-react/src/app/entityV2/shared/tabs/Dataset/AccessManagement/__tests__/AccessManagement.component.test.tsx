import { InMemoryCache } from '@apollo/client';
import { MockedProvider } from '@apollo/client/testing';
import { render, screen, waitFor } from '@testing-library/react';
import React from 'react';

import EntityContext from '@app/entityV2/shared/EntityContext';
import AccessManagement from '@app/entityV2/shared/tabs/Dataset/AccessManagement/AccessManagement';
import CustomThemeProvider from '@src/CustomThemeProvider';
import possibleTypesResult from '@src/possibleTypes.generated';

import { GetExternalRolesDocument } from '@graphql/entity.generated';
import { EntityType } from '@types';

const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:databricks,db.schema.table,PROD)';
const DATA_PRODUCT_URN = 'urn:li:dataProduct:test-data-product';

const renderWithEntity = (urn: string, entityType: EntityType, mocks: any[]) =>
    render(
        <MockedProvider mocks={mocks} cache={new InMemoryCache({ possibleTypes: possibleTypesResult.possibleTypes })}>
            <CustomThemeProvider>
                <EntityContext.Provider
                    value={{
                        urn,
                        entityType,
                        entityData: null,
                        loading: false,
                        baseEntity: null,
                        updateEntity: () => Promise.resolve({}),
                        routeToTab: () => {},
                        refetch: () => Promise.resolve({}),
                        lineage: undefined,
                        dataNotCombinedWithSiblings: null,
                        entityState: { shouldRefetchContents: false, setShouldRefetchContents: () => {} },
                    }}
                >
                    <AccessManagement />
                </EntityContext.Provider>
            </CustomThemeProvider>
        </MockedProvider>,
    );

describe('AccessManagement component', () => {
    it('queries data product access roles when rendered for a DataProduct entity', async () => {
        const mocks = [
            {
                request: {
                    query: GetExternalRolesDocument,
                    variables: { urn: DATA_PRODUCT_URN },
                },
                result: {
                    data: {
                        entity: {
                            __typename: 'DataProduct',
                            urn: DATA_PRODUCT_URN,
                            type: EntityType.DataProduct,
                            access: {
                                __typename: 'Access',
                                roles: [
                                    {
                                        __typename: 'RoleAssociation',
                                        role: {
                                            __typename: 'Role',
                                            id: 'data-product-read-role',
                                            urn: 'urn:li:role:data-product-read-role',
                                            isAssignedToMe: false,
                                            properties: {
                                                __typename: 'RoleProperties',
                                                name: 'Data Product Access Request',
                                                description: 'Request read access to this data product',
                                                type: 'READ',
                                                requestUrl: 'https://example.com/request-data-product',
                                            },
                                        },
                                    },
                                    {
                                        __typename: 'RoleAssociation',
                                        role: {
                                            __typename: 'Role',
                                            id: 'data-product-existing-role',
                                            urn: 'urn:li:role:data-product-existing-role',
                                            isAssignedToMe: true,
                                            properties: {
                                                __typename: 'RoleProperties',
                                                name: 'Data Product Existing Access',
                                                description: 'Already granted data product access',
                                                type: 'READ',
                                                requestUrl: 'https://example.com/existing-data-product',
                                            },
                                        },
                                    },
                                ],
                            },
                        },
                    },
                },
            },
        ];

        renderWithEntity(DATA_PRODUCT_URN, EntityType.DataProduct, mocks);

        await waitFor(() => {
            expect(screen.getByText('Data Product Access Request')).toBeInTheDocument();
        });

        expect(screen.getByText('Request read access to this data product')).toBeInTheDocument();
        expect(screen.getByText('Data Product Existing Access')).toBeInTheDocument();
        expect(screen.getByRole('button', { name: 'Request access' })).toBeEnabled();
        expect(screen.getByRole('button', { name: 'Access already granted' })).toBeDisabled();
    });

    it('queries dataset access roles when rendered for a Dataset entity', async () => {
        const mocks = [
            {
                request: {
                    query: GetExternalRolesDocument,
                    variables: { urn: DATASET_URN },
                },
                result: {
                    data: {
                        entity: {
                            __typename: 'Dataset',
                            urn: DATASET_URN,
                            type: EntityType.Dataset,
                            access: {
                                __typename: 'Access',
                                roles: [
                                    {
                                        __typename: 'RoleAssociation',
                                        role: {
                                            __typename: 'Role',
                                            id: 'dataset-read-role',
                                            urn: 'urn:li:role:dataset-read-role',
                                            isAssignedToMe: false,
                                            properties: {
                                                __typename: 'RoleProperties',
                                                name: 'Dataset Access Request',
                                                description: 'Request access to this dataset',
                                                type: 'READ',
                                                requestUrl: 'https://example.com/request-dataset',
                                            },
                                        },
                                    },
                                ],
                            },
                        },
                    },
                },
            },
        ];

        renderWithEntity(DATASET_URN, EntityType.Dataset, mocks);

        await waitFor(() => {
            expect(screen.getByText('Dataset Access Request')).toBeInTheDocument();
        });

        expect(screen.getByText('Request access to this dataset')).toBeInTheDocument();
        expect(screen.getByRole('button', { name: 'Request access' })).toBeEnabled();
    });
});
