import i18next from 'i18next';

import { capitalizeFirstLetterOnly } from '@app/sharedV2/textUtil';

// Subtypes DataHub stores as constant-style IDs, and the label key for each.
const SUBTYPE_LABEL_KEYS: Record<string, string> = {
    SERVICE_ACCOUNT: 'serviceAccount',
    MCP_TOOL: 'mcpTool',
    REST_ENDPOINT: 'restEndpoint',
    GRPC_METHOD: 'grpcMethod',
    GRAPHQL_OPERATION: 'graphqlOperation',
    FUNCTION: 'function',
    MCP_SERVER: 'mcpServer',
    MCP: 'mcp',
    REST_API: 'restApi',
    GRPC: 'grpc',
    GRAPHQL: 'graphql',
    SERVICE: 'service',
};

function getLabel(key: string): string {
    return i18next.t(`entity.types:subType.${key}`);
}

export function getSubTypeDisplayName(subType?: string | null): string | undefined {
    if (!subType) {
        return undefined;
    }
    const key = SUBTYPE_LABEL_KEYS[subType];
    if (key) {
        return getLabel(key);
    }
    // Some callers format a value that was already formatted; capitalizing would turn "gRPC" into "GRPC".
    if (Object.values(SUBTYPE_LABEL_KEYS).some((labelKey) => getLabel(labelKey) === subType)) {
        return subType;
    }
    return capitalizeFirstLetterOnly(subType);
}
