import get from 'lodash/get';
import omit from 'lodash/omit';
import set from 'lodash/set';

import { FieldType, RecipeField } from '@app/ingestV2/source/builder/RecipeForm/common';

// Field paths for Snowflake authentication
const authTypeFieldPath = 'source.config.authentication_type';
const passwordFieldPath = 'source.config.password';
const privateKeyFieldPath = 'source.config.private_key';
const privateKeyPathFieldPath = 'source.config.private_key_path';
const privateKeyPasswordFieldPath = 'source.config.private_key_password';
const tokenFieldPath = 'source.config.token';
const workloadIdentityProviderFieldPath = 'source.config.workload_identity_provider';

const KEY_PAIR_AUTHENTICATOR = 'KEY_PAIR_AUTHENTICATOR';
const DEFAULT_AUTHENTICATOR = 'DEFAULT_AUTHENTICATOR';
const WORKLOAD_IDENTITY_AUTHENTICATOR = 'WORKLOAD_IDENTITY_AUTHENTICATOR';

/**
 * Writes the selected authentication type to the recipe and clears stale credentials
 * belonging to the other auth types. Without setting the field explicitly, the YAML
 * recipe would omit `authentication_type` and Snowflake would fall back to the
 * default authenticator regardless of the user's selection.
 *
 * @param recipe - The current recipe configuration
 * @param value - The authentication type selected in the form
 * @returns Updated recipe with the new auth type and only its relevant credentials
 */
function setSnowflakeAuthTypeOnRecipe(recipe: any, value: string | undefined): any {
    let updatedRecipe = set({ ...recipe }, authTypeFieldPath, value);

    const passwordFields = [passwordFieldPath];
    const keyPairFields = [privateKeyFieldPath, privateKeyPathFieldPath, privateKeyPasswordFieldPath];
    const oauthTokenFields = [tokenFieldPath];
    const workloadIdentityFields = [workloadIdentityProviderFieldPath];

    // Remove password, OAuth token, and workload identity provider when using key pair authentication
    if (value === KEY_PAIR_AUTHENTICATOR) {
        updatedRecipe = omit(updatedRecipe, [...passwordFields, ...oauthTokenFields, ...workloadIdentityFields]);
    }
    // Remove key pair credentials, OAuth token, and workload identity provider when using username/password authentication
    else if (value === DEFAULT_AUTHENTICATOR) {
        updatedRecipe = omit(updatedRecipe, [...keyPairFields, ...oauthTokenFields, ...workloadIdentityFields]);
    }
    // Remove password, key pair credentials, and OAuth token when using workload identity authentication
    else if (value === WORKLOAD_IDENTITY_AUTHENTICATOR) {
        updatedRecipe = omit(updatedRecipe, [...passwordFields, ...keyPairFields, ...oauthTokenFields]);
    }
    // For any other auth type or undefined, clean up all credential fields
    else {
        updatedRecipe = omit(updatedRecipe, [
            ...passwordFields,
            ...keyPairFields,
            ...oauthTokenFields,
            ...workloadIdentityFields,
        ]);
    }

    return updatedRecipe;
}

/**
 * Infers the authentication type from existing recipe credentials.
 * This allows proper form display when editing recipes created via YAML without explicit auth_type.
 *
 * @param recipe - The recipe configuration to inspect
 * @returns The inferred authentication type
 */
export function getSnowflakeAuthTypeFromRecipe(recipe: any): string {
    const authType = get(recipe, authTypeFieldPath);
    if (authType) {
        return authType;
    }
    // The UI does not always write authentication_type.
    const hasPassword = !!get(recipe, passwordFieldPath);
    const hasPrivateKey = !!get(recipe, privateKeyFieldPath);
    if (hasPassword && !hasPrivateKey) {
        return DEFAULT_AUTHENTICATOR;
    }
    return KEY_PAIR_AUTHENTICATOR;
}

/**
 * Creates a validator that requires a field value when a specific authentication type is selected.
 * This eliminates duplication across multiple field validators that check authentication type.
 *
 * @param requiredAuthType - The authentication type that requires this field
 * @param fieldLabel - The human-readable label for the field (e.g., 'Password', 'Private Key')
 * @param authTypeLabel - The human-readable label for the auth type (e.g., 'Username & Password', 'Private Key')
 * @returns A validator rule that can be used in RecipeField.rules
 */
function createAuthTypeValidator(requiredAuthType: string, fieldLabel: string, authTypeLabel: string) {
    return ({ getFieldValue }) => ({
        validator(_, value) {
            const authType = getFieldValue('authentication_type') || KEY_PAIR_AUTHENTICATOR;
            if (authType === requiredAuthType && !value) {
                return Promise.reject(new Error(`${fieldLabel} is required for ${authTypeLabel} authentication`));
            }
            return Promise.resolve();
        },
    });
}

export const SNOWFLAKE_ACCOUNT_ID: RecipeField = {
    name: 'account_id',
    label: 'Account ID',
    helper: 'Snowflake Account Identifier',
    tooltip:
        'The Snowflake Account Identifier e.g. myorg-account123, account123-eu-central-1, account123.west-us-2.azure',
    type: FieldType.TEXT,
    fieldPath: 'source.config.account_id',
    placeholder: 'xyz123',
    rules: null,
    required: true,
};

export const SNOWFLAKE_WAREHOUSE: RecipeField = {
    name: 'warehouse',
    label: 'Warehouse',
    helper: 'Snowflake Warehouse name',
    tooltip: 'The name of the Snowflake Warehouse to extract metadata from.',
    type: FieldType.TEXT,
    fieldPath: 'source.config.warehouse',
    placeholder: 'COMPUTE_WH',
    rules: null,
    required: true,
};

export const SNOWFLAKE_USERNAME: RecipeField = {
    name: 'username',
    label: 'Username',
    helper: 'Snowflake username for metadata',
    tooltip: 'Snowflake username. Optional when using Workload Identity authentication.',
    type: FieldType.TEXT,
    fieldPath: 'source.config.username',
    placeholder: 'snowflake',
    rules: null,
    dynamicRequired: (values) =>
        (values?.authentication_type || KEY_PAIR_AUTHENTICATOR) !== WORKLOAD_IDENTITY_AUTHENTICATOR,
};

export const SNOWFLAKE_AUTHENTICATION_TYPE: RecipeField = {
    name: 'authentication_type',
    label: 'Authentication Type',
    helper: 'Choose how to authenticate',
    tooltip: 'Choose the authentication method for connecting to Snowflake.',
    type: FieldType.SELECT,
    fieldPath: authTypeFieldPath,
    options: [
        { label: 'Private Key', value: KEY_PAIR_AUTHENTICATOR },
        { label: 'Username & Password', value: DEFAULT_AUTHENTICATOR },
        { label: 'Workload Identity', value: WORKLOAD_IDENTITY_AUTHENTICATOR },
    ],
    placeholder: KEY_PAIR_AUTHENTICATOR,
    rules: [{ required: true, message: 'Authentication Type is required' }],
    required: true,
    setValueOnRecipeOverride: setSnowflakeAuthTypeOnRecipe,
    getValueFromRecipeOverride: getSnowflakeAuthTypeFromRecipe,
};

export const SNOWFLAKE_PASSWORD: RecipeField = {
    name: 'password',
    label: 'Password',
    helper: 'Snowflake password for user',
    tooltip: 'Snowflake password. Required when using Username & Password authentication.',
    type: FieldType.SECRET,
    fieldPath: 'source.config.password',
    placeholder: 'password',
    rules: [createAuthTypeValidator(DEFAULT_AUTHENTICATOR, 'Password', 'Username & Password')],
    required: false,
    dynamicHidden: (values) => (values?.authentication_type || KEY_PAIR_AUTHENTICATOR) !== DEFAULT_AUTHENTICATOR,
};

export const SNOWFLAKE_PRIVATE_KEY: RecipeField = {
    name: 'private_key',
    label: 'Private Key',
    helper: 'RSA private key for authentication',
    tooltip:
        'RSA private key for key pair authentication. Paste the entire PEM-formatted private key including BEGIN/END markers.',
    type: FieldType.SECRET,
    fieldPath: 'source.config.private_key',
    placeholder: '-----BEGIN PRIVATE KEY-----\n...\n-----END PRIVATE KEY-----',
    rules: [createAuthTypeValidator(KEY_PAIR_AUTHENTICATOR, 'Private Key', 'Private Key')],
    required: false,
    dynamicHidden: (values) => (values?.authentication_type || KEY_PAIR_AUTHENTICATOR) !== KEY_PAIR_AUTHENTICATOR,
};

export const SNOWFLAKE_PRIVATE_KEY_PASSWORD: RecipeField = {
    name: 'private_key_password',
    label: 'Private Key Password',
    helper: 'Password if your key is encrypted (optional)',
    tooltip: 'Password for the private key if it is encrypted. Leave blank if your private key is not encrypted.',
    type: FieldType.SECRET,
    fieldPath: 'source.config.private_key_password',
    placeholder: 'Leave blank if key is not encrypted',
    rules: null,
    required: false,
    dynamicHidden: (values) => (values?.authentication_type || KEY_PAIR_AUTHENTICATOR) !== KEY_PAIR_AUTHENTICATOR,
};

export const SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER: RecipeField = {
    name: 'workload_identity_provider',
    label: 'Workload Identity Provider',
    helper: 'Cloud provider for workload identity federation',
    tooltip:
        'Cloud provider whose workload identity attests this connection to Snowflake. Required when using Workload Identity authentication.',
    type: FieldType.SELECT,
    fieldPath: workloadIdentityProviderFieldPath,
    options: [
        { label: 'AWS', value: 'AWS' },
        { label: 'Azure', value: 'AZURE' },
        { label: 'GCP', value: 'GCP' },
    ],
    placeholder: 'Select a cloud provider',
    rules: [
        createAuthTypeValidator(WORKLOAD_IDENTITY_AUTHENTICATOR, 'Workload Identity Provider', 'Workload Identity'),
    ],
    required: false,
    dynamicRequired: (values) =>
        (values?.authentication_type || KEY_PAIR_AUTHENTICATOR) === WORKLOAD_IDENTITY_AUTHENTICATOR,
    dynamicHidden: (values) =>
        (values?.authentication_type || KEY_PAIR_AUTHENTICATOR) !== WORKLOAD_IDENTITY_AUTHENTICATOR,
    getValueFromRecipeOverride: (recipe: any) => {
        const provider = get(recipe, workloadIdentityProviderFieldPath);
        return typeof provider === 'string' ? provider.toUpperCase() : provider;
    },
};

export const SNOWFLAKE_ROLE: RecipeField = {
    name: 'role',
    label: 'Role',
    helper: 'Snowflake Role for metadata',
    tooltip: 'The Role to use when extracting metadata from Snowflake.',
    type: FieldType.TEXT,
    fieldPath: 'source.config.role',
    placeholder: 'datahub_role',
    rules: null,
    required: true,
};
