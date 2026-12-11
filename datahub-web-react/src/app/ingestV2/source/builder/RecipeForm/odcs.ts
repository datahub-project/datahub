import i18next from 'i18next';
import get from 'lodash/get';
import omit from 'lodash/omit';

import { FieldType, RecipeField, setFieldValueOnRecipe } from '@app/ingestV2/source/builder/RecipeForm/common';

export const ODCS_LOCATION_LOCAL = 'local';
export const ODCS_LOCATION_S3 = 's3';
export const ODCS_LOCATION_GCS = 'gcs';
export const ODCS_LOCATION_HTTP = 'http';
export const ODCS_LOCATION_GIT = 'git';

const sourceLocationFieldPath = 'source.config.source_location';
const awsConnectionFieldPath = 'source.config.aws_connection';
const gcsConnectionFieldPath = 'source.config.gcs_connection';
const gitInfoFieldPath = 'source.config.git_info';
const httpConnectionFieldPath = 'source.config.http_connection';
const pathFieldPath = 'source.config.path';

// `source_location` is form-only (the connector rejects unknown keys): it only
// controls which credential fields the form shows. We never write it, and we
// drop the credentials of every location other than the selected one.
function setOdcsSourceLocationOnRecipe(recipe: any, value: string | undefined): any {
    let updatedRecipe = omit({ ...recipe }, [sourceLocationFieldPath]);
    if (value !== ODCS_LOCATION_S3) updatedRecipe = omit(updatedRecipe, [awsConnectionFieldPath]);
    if (value !== ODCS_LOCATION_GCS) updatedRecipe = omit(updatedRecipe, [gcsConnectionFieldPath]);
    if (value !== ODCS_LOCATION_GIT) updatedRecipe = omit(updatedRecipe, [gitInfoFieldPath]);
    if (value !== ODCS_LOCATION_HTTP) updatedRecipe = omit(updatedRecipe, [httpConnectionFieldPath]);
    return updatedRecipe;
}

// Infers the source location for a YAML-authored recipe so the form opens on the
// right fields: git if a repo is set, otherwise the scheme of the first path.
function getOdcsSourceLocationFromRecipe(recipe: any): string | undefined {
    if (get(recipe, gitInfoFieldPath)) return ODCS_LOCATION_GIT;
    const rawPath = get(recipe, pathFieldPath);
    const paths: string[] = Array.isArray(rawPath) ? rawPath : [rawPath];
    const first = paths.find((p) => typeof p === 'string' && p.trim() !== '');
    if (typeof first !== 'string') return undefined;
    const p = first.trim().toLowerCase();
    if (p.startsWith('s3://')) return ODCS_LOCATION_S3;
    if (p.startsWith('gs://')) return ODCS_LOCATION_GCS;
    if (p.startsWith('http://') || p.startsWith('https://')) return ODCS_LOCATION_HTTP;
    return ODCS_LOCATION_LOCAL;
}

// Translation keys, resolved when the rule runs so the message follows the UI language.
function createLocationRequiredValidator(requiredLocation: string, fieldKey: string, locationKey: string) {
    return ({ getFieldValue }) => ({
        validator(_, value) {
            if (getFieldValue('source_location') === requiredLocation && !value) {
                return Promise.reject(
                    new Error(
                        i18next.t('ingestion.sourceBuilder:odcs.validation.requiredForLocation', {
                            field: i18next.t(`ingestion.sourceBuilder:odcs.${fieldKey}.label`),
                            location: i18next.t(`ingestion.sourceBuilder:odcs.validation.${locationKey}`),
                        }),
                    ),
                );
            }
            return Promise.resolve();
        },
    });
}

export const ODCS_PATH: RecipeField = {
    name: 'path',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.path.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.path.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.path.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: pathFieldPath,
    get placeholder() {
        return i18next.t('ingestion.sourceBuilder:odcs.path.placeholder');
    },
    rules: null,
    required: true,
};

export const ODCS_SOURCE_LOCATION: RecipeField = {
    name: 'source_location',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.sourceLocation.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.sourceLocation.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.sourceLocation.tooltip');
    },
    type: FieldType.SELECT,
    fieldPath: sourceLocationFieldPath,
    get options() {
        return [
            { label: i18next.t('ingestion.sourceBuilder:odcs.sourceLocation.local'), value: ODCS_LOCATION_LOCAL },
            { label: i18next.t('ingestion.sourceBuilder:odcs.sourceLocation.s3'), value: ODCS_LOCATION_S3 },
            { label: i18next.t('ingestion.sourceBuilder:odcs.sourceLocation.gcs'), value: ODCS_LOCATION_GCS },
            { label: i18next.t('ingestion.sourceBuilder:odcs.sourceLocation.http'), value: ODCS_LOCATION_HTTP },
            { label: i18next.t('ingestion.sourceBuilder:odcs.sourceLocation.git'), value: ODCS_LOCATION_GIT },
        ];
    },
    get placeholder() {
        return i18next.t('ingestion.sourceBuilder:odcs.sourceLocation.placeholder');
    },
    rules: null,
    required: false,
    setValueOnRecipeOverride: setOdcsSourceLocationOnRecipe,
    getValueFromRecipeOverride: getOdcsSourceLocationFromRecipe,
};

export const ODCS_STRICT_VALIDATION: RecipeField = {
    name: 'strict_validation',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.strictValidation.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.strictValidation.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.strict_validation',
    rules: null,
};

// For options the connector turns on by default: an absent key shows checked.
const checkedUnlessFalse = (fieldPath: string) => (recipe: any) => get(recipe, fieldPath) !== false;

export const ODCS_EMIT_ASSERTIONS: RecipeField = {
    name: 'emit_assertions',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.emitAssertions.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.emitAssertions.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.emit_assertions',
    rules: null,
    getValueFromRecipeOverride: checkedUnlessFalse('source.config.emit_assertions'),
};

export const ODCS_EMIT_SCHEMA_ASSERTION: RecipeField = {
    name: 'emit_schema_assertion',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.emitSchemaAssertion.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.emitSchemaAssertion.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.emit_schema_assertion',
    rules: null,
    getValueFromRecipeOverride: checkedUnlessFalse('source.config.emit_schema_assertion'),
};

export const ODCS_EMIT_LOGICAL_PARENT: RecipeField = {
    name: 'emit_logical_parent',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.emitLogicalParent.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.emitLogicalParent.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.emit_logical_parent',
    rules: null,
    getValueFromRecipeOverride: checkedUnlessFalse('source.config.emit_logical_parent'),
};

// Remote sourcing: pull contracts from a Git repository. Non-URI `path` entries
// are resolved relative to the checkout. Uses deploy_key (SSH key content) rather
// than a key file so it works in managed ingestion, matching the LookML source.
export const ODCS_GIT_INFO_REPO: RecipeField = {
    name: 'git_info.repo',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.gitRepo.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.gitRepo.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.gitRepo.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: 'source.config.git_info.repo',
    placeholder: 'my-org/data-contracts',
    rules: [createLocationRequiredValidator(ODCS_LOCATION_GIT, 'gitRepo', 'gitSource')],
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_GIT,
    dynamicRequired: (values) => values?.source_location === ODCS_LOCATION_GIT,
};

export const ODCS_GIT_INFO_BRANCH: RecipeField = {
    name: 'git_info.branch',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.gitBranch.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.gitBranch.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.gitBranch.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: 'source.config.git_info.branch',
    placeholder: 'main',
    rules: null,
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_GIT,
};

const odcsDeployKeyFieldPath = 'source.config.git_info.deploy_key';
export const ODCS_GIT_INFO_DEPLOY_KEY: RecipeField = {
    name: 'git_info.deploy_key',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.gitDeployKey.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.gitDeployKey.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.gitDeployKey.tooltip');
    },
    type: FieldType.SECRET,
    fieldPath: odcsDeployKeyFieldPath,
    placeholder: '-----BEGIN OPENSSH PRIVATE KEY-----\n...',
    rules: null,
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_GIT,
    setValueOnRecipeOverride: (recipe: any, value: string) => {
        const valueWithNewLine = value ? `${value}\n` : value;
        return setFieldValueOnRecipe(recipe, valueWithNewLine, odcsDeployKeyFieldPath);
    },
};

// Remote sourcing: object-store credentials for s3:// URIs in Path. Leave the
// keys blank to fall back to ambient AWS credentials (instance role, profile,
// or environment); for roles or profiles, complete aws_connection in the YAML.
export const ODCS_AWS_ACCESS_KEY_ID: RecipeField = {
    name: 'aws_connection.aws_access_key_id',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.awsAccessKeyId.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.awsAccessKeyId.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.awsAccessKeyId.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: 'source.config.aws_connection.aws_access_key_id',
    placeholder: 'AKIA...',
    rules: null,
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_S3,
};

export const ODCS_AWS_SECRET_ACCESS_KEY: RecipeField = {
    name: 'aws_connection.aws_secret_access_key',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.awsSecretAccessKey.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.awsSecretAccessKey.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.awsSecretAccessKey.tooltip');
    },
    type: FieldType.SECRET,
    fieldPath: 'source.config.aws_connection.aws_secret_access_key',
    placeholder: 'aws-secret-access-key',
    rules: null,
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_S3,
};

export const ODCS_AWS_REGION: RecipeField = {
    name: 'aws_connection.aws_region',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.awsRegion.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.awsRegion.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.awsRegion.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: 'source.config.aws_connection.aws_region',
    placeholder: 'us-east-1',
    rules: [createLocationRequiredValidator(ODCS_LOCATION_S3, 'awsRegion', 's3Source')],
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_S3,
    dynamicRequired: (values) => values?.source_location === ODCS_LOCATION_S3,
};

export const ODCS_GCS_HMAC_KEY_ID: RecipeField = {
    name: 'gcs_connection.credential.hmac_access_id',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.gcsHmacKeyId.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.gcsHmacKeyId.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.gcsHmacKeyId.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: 'source.config.gcs_connection.credential.hmac_access_id',
    placeholder: 'GOOG1E...',
    rules: [createLocationRequiredValidator(ODCS_LOCATION_GCS, 'gcsHmacKeyId', 'gcsSource')],
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_GCS,
    dynamicRequired: (values) => values?.source_location === ODCS_LOCATION_GCS,
};

export const ODCS_GCS_HMAC_KEY_SECRET: RecipeField = {
    name: 'gcs_connection.credential.hmac_access_secret',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.gcsHmacKeySecret.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.gcsHmacKeySecret.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.gcsHmacKeySecret.tooltip');
    },
    type: FieldType.SECRET,
    fieldPath: 'source.config.gcs_connection.credential.hmac_access_secret',
    placeholder: 'hmac-secret',
    rules: [createLocationRequiredValidator(ODCS_LOCATION_GCS, 'gcsHmacKeySecret', 'gcsSource')],
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_GCS,
    dynamicRequired: (values) => values?.source_location === ODCS_LOCATION_GCS,
};

// Remote sourcing: authentication for http(s):// URLs in Path. Bearer token and
// HTTP basic auth are mutually exclusive; leave both blank for public URLs.
export const ODCS_HTTP_TOKEN: RecipeField = {
    name: 'http_connection.token',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.httpToken.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.httpToken.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.httpToken.tooltip');
    },
    type: FieldType.SECRET,
    fieldPath: 'source.config.http_connection.token',
    placeholder: 'my-bearer-token',
    rules: null,
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_HTTP,
};

export const ODCS_HTTP_USERNAME: RecipeField = {
    name: 'http_connection.username',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.httpUsername.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.httpUsername.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.httpUsername.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: 'source.config.http_connection.username',
    placeholder: 'username',
    rules: null,
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_HTTP,
};

export const ODCS_HTTP_PASSWORD: RecipeField = {
    name: 'http_connection.password',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.httpPassword.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.httpPassword.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.httpPassword.tooltip');
    },
    type: FieldType.SECRET,
    fieldPath: 'source.config.http_connection.password',
    placeholder: 'password',
    rules: null,
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_HTTP,
};

// Checkbox is inverted from the backend field: checked means verify_ssl=false.
// Unchecked drops the key so the connector keeps its safe default (verify on).
const odcsVerifySslFieldPath = 'source.config.http_connection.verify_ssl';
export const ODCS_HTTP_VERIFY_SSL: RecipeField = {
    name: 'http_connection.disable_ssl_verification',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.disableTlsVerification.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.disableTlsVerification.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.disableTlsVerification.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: odcsVerifySslFieldPath,
    rules: null,
    dynamicHidden: (values) => values?.source_location !== ODCS_LOCATION_HTTP,
    getValueFromRecipeOverride: (recipe: any) => get(recipe, odcsVerifySslFieldPath) === false,
    setValueOnRecipeOverride: (recipe: any, value: boolean) => {
        if (value) return setFieldValueOnRecipe(recipe, false, odcsVerifySslFieldPath);
        return omit({ ...recipe }, [odcsVerifySslFieldPath]);
    },
};

export const ODCS_DATA_CONTRACT_URN_ENTITY = 'ENTITY';
export const ODCS_DATA_CONTRACT_URN_ID = 'ID';

// The connector accepts either case; the form shows the connector default when unset.
const dataContractUrnFieldPath = 'source.config.data_contract_urn';
const dataContractUrnPrefixFieldPath = 'source.config.data_contract_urn_prefix';
export const ODCS_DATA_CONTRACT_URN: RecipeField = {
    name: 'data_contract_urn',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.dataContractUrn.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.dataContractUrn.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.dataContractUrn.tooltip');
    },
    type: FieldType.SELECT,
    fieldPath: dataContractUrnFieldPath,
    // Always has a value (ENTITY when the recipe has none), so it can't be cleared.
    required: true,
    get options() {
        return [
            {
                label: i18next.t('ingestion.sourceBuilder:odcs.dataContractUrn.entity'),
                value: ODCS_DATA_CONTRACT_URN_ENTITY,
            },
            { label: i18next.t('ingestion.sourceBuilder:odcs.dataContractUrn.id'), value: ODCS_DATA_CONTRACT_URN_ID },
        ];
    },
    rules: null,
    getValueFromRecipeOverride: (recipe: any) => {
        const value = get(recipe, dataContractUrnFieldPath);
        return typeof value === 'string' ? value.toUpperCase() : ODCS_DATA_CONTRACT_URN_ENTITY;
    },
    // The connector rejects a prefix outside ID mode, so drop the hidden prefix.
    setValueOnRecipeOverride: (recipe: any, value: string) => {
        const updated = setFieldValueOnRecipe(recipe, value, dataContractUrnFieldPath);
        return value === ODCS_DATA_CONTRACT_URN_ID ? updated : omit(updated, [dataContractUrnPrefixFieldPath]);
    },
};

export const ODCS_DATA_CONTRACT_URN_PREFIX: RecipeField = {
    name: 'data_contract_urn_prefix',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.dataContractUrnPrefix.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.dataContractUrnPrefix.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.dataContractUrnPrefix.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: dataContractUrnPrefixFieldPath,
    placeholder: 'my-org/data-contracts',
    rules: null,
    dynamicHidden: (values) => values?.data_contract_urn !== ODCS_DATA_CONTRACT_URN_ID,
};

// The connector rejects binding without ID-keyed contracts and the logical parent
// switch, so the form says so before the recipe is saved.
export const ODCS_BIND_TO_PHYSICAL_DATASET: RecipeField = {
    name: 'bind_to_physical_dataset',
    get label() {
        return i18next.t('ingestion.sourceBuilder:odcs.bindToPhysicalDataset.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:odcs.bindToPhysicalDataset.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:odcs.bindToPhysicalDataset.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.bind_to_physical_dataset',
    rules: [
        ({ getFieldValue }) => ({
            validator(_, value) {
                if (
                    value &&
                    (getFieldValue('data_contract_urn') !== ODCS_DATA_CONTRACT_URN_ID ||
                        getFieldValue('emit_logical_parent') === false)
                ) {
                    return Promise.reject(
                        new Error(i18next.t('ingestion.sourceBuilder:odcs.validation.bindNeedsIdUrns')),
                    );
                }
                return Promise.resolve();
            },
        }),
    ],
};
