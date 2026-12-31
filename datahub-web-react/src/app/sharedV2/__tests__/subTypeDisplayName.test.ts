import { getSubTypeDisplayName } from '@app/sharedV2/subTypeDisplayName';

describe('getSubTypeDisplayName', () => {
    it('labels the constant-style subtypes DataHub stores', () => {
        expect(getSubTypeDisplayName('SERVICE_ACCOUNT')).toBe('Service Account');
        expect(getSubTypeDisplayName('MCP_TOOL')).toBe('MCP Tool');
        expect(getSubTypeDisplayName('GRPC_METHOD')).toBe('gRPC Method');
        expect(getSubTypeDisplayName('GRAPHQL_OPERATION')).toBe('GraphQL Operation');
        expect(getSubTypeDisplayName('REST_API')).toBe('REST API');
        expect(getSubTypeDisplayName('FUNCTION')).toBe('Function');
    });

    it('leaves other subtypes as before, only capitalizing the first letter', () => {
        expect(getSubTypeDisplayName('Table')).toBe('Table');
        expect(getSubTypeDisplayName('view')).toBe('View');
        expect(getSubTypeDisplayName('QVD')).toBe('QVD');
        expect(getSubTypeDisplayName('SQL_VIEW')).toBe('SQL_VIEW');
    });

    it.each(['SERVICE_ACCOUNT', 'MCP_TOOL', 'GRPC_METHOD', 'GRPC', 'GRAPHQL_OPERATION', 'Table', 'QVD'])(
        'formatting %s twice gives the same label as once',
        (subType) => {
            const once = getSubTypeDisplayName(subType);
            expect(getSubTypeDisplayName(once)).toBe(once);
        },
    );

    it('returns undefined for a missing subtype', () => {
        expect(getSubTypeDisplayName(undefined)).toBeUndefined();
        expect(getSubTypeDisplayName('')).toBeUndefined();
    });
});
