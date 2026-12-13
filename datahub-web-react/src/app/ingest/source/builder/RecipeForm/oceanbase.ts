import { FieldType, RecipeField } from '@app/ingest/source/builder/RecipeForm/common';

export const OCEANBASE = 'oceanbase';

export const OCEANBASE_HOST_PORT: RecipeField = {
    name: 'host_port',
    label: 'Host and Port',
    tooltip:
        "The host and port where OceanBase is running. For example, 'oceanbase-server:2881', or the OBProxy address (port 2883 by default). Note: this host must be accessible on the network where DataHub is running (or allowed via an IP Allow List, AWS PrivateLink, etc).",
    type: FieldType.TEXT,
    fieldPath: 'source.config.host_port',
    placeholder: 'oceanbase-server:2881',
    required: true,
    rules: null,
};

export const OCEANBASE_DATABASE: RecipeField = {
    name: 'database',
    label: 'Database',
    tooltip: 'Ingest metadata for a specific Database. Leave empty to ingest every user database in the tenant.',
    type: FieldType.TEXT,
    fieldPath: 'source.config.database',
    placeholder: 'my_db',
    required: false,
    rules: null,
};

export const OCEANBASE_USERNAME: RecipeField = {
    name: 'username',
    label: 'Username',
    tooltip:
        "The OceanBase username used to extract metadata. When connecting through OBProxy, include the tenant, for example 'user@tenant' or 'user@tenant#cluster'.",
    type: FieldType.TEXT,
    fieldPath: 'source.config.username',
    placeholder: 'user@tenant',
    required: true,
    rules: null,
};

export const OCEANBASE_PASSWORD: RecipeField = {
    name: 'password',
    label: 'Password',
    tooltip: 'The OceanBase password for the user.',
    type: FieldType.SECRET,
    fieldPath: 'source.config.password',
    placeholder: 'password',
    required: true,
    rules: null,
};
