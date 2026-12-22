import { handleAccessRoles } from '@app/entityV2/shared/tabs/Dataset/AccessManagement/utils';

import { GetExternalRolesQuery } from '@graphql/entity.generated';
import { EntityType } from '@types';

describe('handleAccessRoles (EntityV2)', () => {
    it('should properly map external roles using isAssignedToMe field', () => {
        const externalRolesQuery: GetExternalRolesQuery = {
            entity: {
                urn: 'urn:li:dataset:test',
                type: EntityType.Dataset,
                access: {
                    roles: [
                        {
                            role: {
                                id: 'test-role-granted',
                                properties: {
                                    name: 'Test Role Granted',
                                    description:
                                        'This role access is required by the developers to test and deploy the code also adding few more details to check the description length for the given data and hence check the condition of read more and read less ',
                                    type: 'READ',
                                    requestUrl: 'https://www.google.com/role-granted',
                                },
                                urn: 'urn:li:role:test-role-granted',
                                isAssignedToMe: true,
                            },
                        },
                        {
                            role: {
                                id: 'test-role-not-granted',
                                properties: {
                                    name: 'Test Role Not Granted',
                                    description:
                                        'This role access is required by the developers to test and deploy the code also adding few more details to check the description length for the given data and hence check the condition of read more and read less ',
                                    type: 'READ',
                                    requestUrl: 'https://www.google.com/role-not-granted',
                                },
                                urn: 'urn:li:role:test-role-not-granted',
                                isAssignedToMe: false,
                            },
                        },
                    ],
                },
                __typename: 'Dataset',
            },
        };

        const externalRole = handleAccessRoles(externalRolesQuery);
        expect(externalRole).toHaveLength(2);
        expect(externalRole).toMatchObject([
            {
                name: 'Test Role Granted',
                description:
                    'This role access is required by the developers to test and deploy the code also adding few more details to check the description length for the given data and hence check the condition of read more and read less ',
                accessType: 'READ',
                hasAccess: true, // Should be true since isAssignedToMe is true
                url: 'https://www.google.com/role-granted',
            },
            {
                name: 'Test Role Not Granted',
                description:
                    'This role access is required by the developers to test and deploy the code also adding few more details to check the description length for the given data and hence check the condition of read more and read less ',
                accessType: 'READ',
                hasAccess: false, // Should be false since isAssignedToMe is false
                url: 'https://www.google.com/role-not-granted',
            },
        ]);
    });

    it('should return empty array when no access data is provided', () => {
        const externalRolesQuery: GetExternalRolesQuery = {
            entity: {
                urn: 'urn:li:dataset:test',
                type: EntityType.Dataset,
                access: null,
                __typename: 'Dataset',
            },
        };
        const externalRole = handleAccessRoles(externalRolesQuery);
        expect(externalRole).toHaveLength(0);
        expect(externalRole).toEqual([]);
    });

    it('should handle roles without isAssignedToMe field gracefully', () => {
        const externalRolesQuery: GetExternalRolesQuery = {
            entity: {
                urn: 'urn:li:dataset:test',
                type: EntityType.Dataset,
                access: {
                    roles: [
                        {
                            role: {
                                id: 'test-role-without-assignment',
                                properties: {
                                    name: 'Test Role Without Assignment',
                                    description: 'A role without isAssignedToMe field',
                                    type: 'READ',
                                    requestUrl: 'https://www.example.com/role',
                                },
                                urn: 'urn:li:role:test-role-without-assignment',
                                // Note: isAssignedToMe is intentionally missing
                            } as any,
                        },
                    ],
                },
                __typename: 'Dataset',
            },
        };

        const externalRole = handleAccessRoles(externalRolesQuery);
        expect(externalRole).toHaveLength(1);
        expect(externalRole[0]).toMatchObject({
            name: 'Test Role Without Assignment',
            description: 'A role without isAssignedToMe field',
            accessType: 'READ',
            hasAccess: undefined, // Should be undefined when isAssignedToMe is not present
            url: 'https://www.example.com/role',
        });
    });

    it('should handle roles with missing properties gracefully', () => {
        const externalRolesQuery: GetExternalRolesQuery = {
            entity: {
                urn: 'urn:li:dataset:test',
                type: EntityType.Dataset,
                access: {
                    roles: [
                        {
                            role: {
                                id: 'minimal-role',
                                properties: {
                                    name: 'Minimal Role',
                                    description: null,
                                    type: null,
                                    requestUrl: null,
                                } as any,
                                urn: 'urn:li:role:minimal-role',
                                isAssignedToMe: false,
                            },
                        },
                    ],
                },
                __typename: 'Dataset',
            },
        };

        const externalRole = handleAccessRoles(externalRolesQuery);
        expect(externalRole).toHaveLength(1);
        expect(externalRole[0]).toMatchObject({
            name: 'Minimal Role',
            description: ' ', // Should fallback to space
            accessType: ' ', // Should fallback to space
            hasAccess: false,
            url: undefined, // Should be undefined when requestUrl is null
        });
    });

    it('should map data product external roles when data product access is provided', () => {
        const dataProductRolesQuery: GetExternalRolesQuery = {
            entity: {
                urn: 'urn:li:dataProduct:test',
                type: EntityType.DataProduct,
                access: {
                    roles: [
                        {
                            role: {
                                id: 'data-product-read-role',
                                properties: {
                                    name: 'Data Product Read Role',
                                    description: 'Access across this data product',
                                    type: 'READ',
                                    requestUrl: 'https://www.example.com/request-data-product',
                                },
                                urn: 'urn:li:role:data-product-read-role',
                                isAssignedToMe: false,
                            },
                        },
                        {
                            role: {
                                id: 'data-product-granted-role',
                                properties: {
                                    name: 'Data Product Granted Role',
                                    description: 'Already granted data product access',
                                    type: 'READ',
                                    requestUrl: 'https://www.example.com/granted-data-product',
                                },
                                urn: 'urn:li:role:data-product-granted-role',
                                isAssignedToMe: true,
                            },
                        },
                    ],
                },
                __typename: 'DataProduct',
            },
        };

        const roles = handleAccessRoles(dataProductRolesQuery);
        expect(roles).toEqual([
            {
                name: 'Data Product Read Role',
                description: 'Access across this data product',
                accessType: 'READ',
                hasAccess: false,
                url: 'https://www.example.com/request-data-product',
            },
            {
                name: 'Data Product Granted Role',
                description: 'Already granted data product access',
                accessType: 'READ',
                hasAccess: true,
                url: 'https://www.example.com/granted-data-product',
            },
        ]);
    });

    it('should return empty array when data product access is null', () => {
        const dataProductRolesQuery: GetExternalRolesQuery = {
            entity: {
                urn: 'urn:li:dataProduct:test',
                type: EntityType.DataProduct,
                access: null,
                __typename: 'DataProduct',
            },
        };

        expect(handleAccessRoles(dataProductRolesQuery)).toEqual([]);
    });
});
