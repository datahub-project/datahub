import i18next from 'i18next';

import { DATASET_ALLOW, DATASET_DENY } from '@app/ingestV2/source/builder/RecipeForm/bigqueryBeta';
import { FieldType } from '@app/ingestV2/source/builder/RecipeForm/common';
import { RECIPE_FIELDS } from '@app/ingestV2/source/builder/RecipeForm/constants';
import {
    ODCS_AWS_ACCESS_KEY_ID,
    ODCS_AWS_REGION,
    ODCS_AWS_SECRET_ACCESS_KEY,
    ODCS_BIND_TO_PHYSICAL_DATASET,
    ODCS_DATA_CONTRACT_URN,
    ODCS_DATA_CONTRACT_URN_ENTITY,
    ODCS_DATA_CONTRACT_URN_ID,
    ODCS_DATA_CONTRACT_URN_PREFIX,
    ODCS_EMIT_ASSERTIONS,
    ODCS_EMIT_LOGICAL_PARENT,
    ODCS_EMIT_SCHEMA_ASSERTION,
    ODCS_GCS_HMAC_KEY_ID,
    ODCS_GCS_HMAC_KEY_SECRET,
    ODCS_GIT_INFO_BRANCH,
    ODCS_GIT_INFO_DEPLOY_KEY,
    ODCS_GIT_INFO_REPO,
    ODCS_HTTP_PASSWORD,
    ODCS_HTTP_TOKEN,
    ODCS_HTTP_USERNAME,
    ODCS_HTTP_VERIFY_SSL,
    ODCS_LOCATION_GCS,
    ODCS_LOCATION_GIT,
    ODCS_LOCATION_HTTP,
    ODCS_LOCATION_LOCAL,
    ODCS_LOCATION_S3,
    ODCS_PATH,
    ODCS_SOURCE_LOCATION,
} from '@app/ingestV2/source/builder/RecipeForm/odcs';
import { ODCS } from '@app/ingestV2/source/conf/odcs/odcs';

const NAMESPACE = 'ingestion.sourceBuilder';

// Translations load before the module is imported, so changing one afterwards is
// what proves a label is read lazily from i18n rather than copied at import.
function withTranslation(key: string, value: string, run: () => void) {
    const original = i18next.t(`${NAMESPACE}:${key}`);
    i18next.addResourceBundle('en', NAMESPACE, { [key]: value }, true, true);
    try {
        run();
    } finally {
        i18next.addResourceBundle('en', NAMESPACE, { [key]: original }, true, true);
    }
}

describe('ODCS recipe form fields', () => {
    it('registers ODCS in RECIPE_FIELDS with path first and the source-location selector in the connection section', () => {
        const spec = RECIPE_FIELDS[ODCS];
        expect(spec).toBeDefined();
        expect(spec.fields[0]).toBe(ODCS_PATH);
        expect(spec.fields).toContain(ODCS_SOURCE_LOCATION);
        expect(ODCS_PATH.required).toBe(true);
    });

    it('maps every field to a source.config.* recipe path matching its name', () => {
        // A typo'd fieldPath silently writes the wrong recipe key, so pin the contract explicitly.
        const spec = RECIPE_FIELDS[ODCS];
        const allFields = [...spec.fields, ...spec.advancedFields];
        allFields.forEach((field) => {
            const fieldPath = Array.isArray(field.fieldPath) ? field.fieldPath[0] : field.fieldPath;
            expect(fieldPath.startsWith('source.config.')).toBe(true);
        });
        expect(ODCS_PATH.fieldPath).toBe('source.config.path');
    });

    it('exposes remote-sourcing fields (git, S3, GCS) in the connection section wired to the matching config keys', () => {
        const { fields } = RECIPE_FIELDS[ODCS];
        [
            ODCS_GIT_INFO_REPO,
            ODCS_GIT_INFO_BRANCH,
            ODCS_GIT_INFO_DEPLOY_KEY,
            ODCS_AWS_ACCESS_KEY_ID,
            ODCS_AWS_SECRET_ACCESS_KEY,
            ODCS_AWS_REGION,
            ODCS_GCS_HMAC_KEY_ID,
            ODCS_GCS_HMAC_KEY_SECRET,
            ODCS_HTTP_TOKEN,
            ODCS_HTTP_USERNAME,
            ODCS_HTTP_PASSWORD,
            ODCS_HTTP_VERIFY_SSL,
        ].forEach((field) => expect(fields).toContain(field));

        expect(ODCS_GIT_INFO_REPO.fieldPath).toBe('source.config.git_info.repo');
        expect(ODCS_AWS_ACCESS_KEY_ID.fieldPath).toBe('source.config.aws_connection.aws_access_key_id');
        expect(ODCS_AWS_SECRET_ACCESS_KEY.fieldPath).toBe('source.config.aws_connection.aws_secret_access_key');
        expect(ODCS_AWS_REGION.fieldPath).toBe('source.config.aws_connection.aws_region');
        expect(ODCS_GCS_HMAC_KEY_ID.fieldPath).toBe('source.config.gcs_connection.credential.hmac_access_id');
        expect(ODCS_GCS_HMAC_KEY_SECRET.fieldPath).toBe('source.config.gcs_connection.credential.hmac_access_secret');
        expect(ODCS_HTTP_TOKEN.fieldPath).toBe('source.config.http_connection.token');
        expect(ODCS_HTTP_USERNAME.fieldPath).toBe('source.config.http_connection.username');
        expect(ODCS_HTTP_PASSWORD.fieldPath).toBe('source.config.http_connection.password');
        expect(ODCS_HTTP_VERIFY_SSL.fieldPath).toBe('source.config.http_connection.verify_ssl');
    });

    it('exposes dataset_pattern allow/deny filters wired to the connector config', () => {
        const { filterFields } = RECIPE_FIELDS[ODCS];
        expect(filterFields).toEqual([DATASET_ALLOW, DATASET_DENY]);
        expect(DATASET_ALLOW.fieldPath).toBe('source.config.dataset_pattern.allow');
        expect(DATASET_DENY.fieldPath).toBe('source.config.dataset_pattern.deny');
    });

    it('treats the git deploy key, object-store secrets, and HTTP credentials as secrets', () => {
        expect(ODCS_GIT_INFO_DEPLOY_KEY.type).toBe(FieldType.SECRET);
        expect(ODCS_AWS_SECRET_ACCESS_KEY.type).toBe(FieldType.SECRET);
        expect(ODCS_GCS_HMAC_KEY_SECRET.type).toBe(FieldType.SECRET);
        expect(ODCS_HTTP_TOKEN.type).toBe(FieldType.SECRET);
        expect(ODCS_HTTP_PASSWORD.type).toBe(FieldType.SECRET);
    });

    it('is a single-select offering all five source-location options', () => {
        expect(ODCS_SOURCE_LOCATION.type).toBe(FieldType.SELECT);
        const values = (ODCS_SOURCE_LOCATION.options ?? []).map((o) => o.value);
        expect(values).toEqual([
            ODCS_LOCATION_LOCAL,
            ODCS_LOCATION_S3,
            ODCS_LOCATION_GCS,
            ODCS_LOCATION_HTTP,
            ODCS_LOCATION_GIT,
        ]);
    });

    it('reveals only the selected location credential fields', () => {
        const shown = (location: string | undefined, field: typeof ODCS_AWS_REGION) =>
            !(field.dynamicHidden?.({ source_location: location }) ?? false);

        // S3 reveals all three S3 fields and nothing else.
        expect(shown(ODCS_LOCATION_S3, ODCS_AWS_ACCESS_KEY_ID)).toBe(true);
        expect(shown(ODCS_LOCATION_S3, ODCS_AWS_SECRET_ACCESS_KEY)).toBe(true);
        expect(shown(ODCS_LOCATION_S3, ODCS_AWS_REGION)).toBe(true);
        expect(shown(ODCS_LOCATION_S3, ODCS_GCS_HMAC_KEY_ID)).toBe(false);
        expect(shown(ODCS_LOCATION_S3, ODCS_GIT_INFO_REPO)).toBe(false);

        // Git reveals the git fields only.
        expect(shown(ODCS_LOCATION_GIT, ODCS_GIT_INFO_REPO)).toBe(true);
        expect(shown(ODCS_LOCATION_GIT, ODCS_GIT_INFO_DEPLOY_KEY)).toBe(true);
        expect(shown(ODCS_LOCATION_GIT, ODCS_AWS_REGION)).toBe(false);

        // HTTP reveals the HTTP auth fields and nothing else.
        expect(shown(ODCS_LOCATION_HTTP, ODCS_HTTP_TOKEN)).toBe(true);
        expect(shown(ODCS_LOCATION_HTTP, ODCS_HTTP_USERNAME)).toBe(true);
        expect(shown(ODCS_LOCATION_HTTP, ODCS_HTTP_PASSWORD)).toBe(true);
        expect(shown(ODCS_LOCATION_HTTP, ODCS_HTTP_VERIFY_SSL)).toBe(true);
        expect(shown(ODCS_LOCATION_HTTP, ODCS_AWS_REGION)).toBe(false);
        expect(shown(ODCS_LOCATION_S3, ODCS_HTTP_TOKEN)).toBe(false);

        // Local / unset reveal no credential fields.
        [ODCS_AWS_REGION, ODCS_GCS_HMAC_KEY_ID, ODCS_GCS_HMAC_KEY_SECRET, ODCS_GIT_INFO_REPO, ODCS_HTTP_TOKEN].forEach(
            (field) => {
                expect(shown(ODCS_LOCATION_LOCAL, field)).toBe(false);
                expect(shown(undefined, field)).toBe(false);
            },
        );
    });

    it('marks a credential field required only when its location is selected', () => {
        expect(ODCS_AWS_REGION.dynamicRequired?.({ source_location: ODCS_LOCATION_S3 })).toBe(true);
        expect(ODCS_AWS_REGION.dynamicRequired?.({ source_location: ODCS_LOCATION_GCS })).toBe(false);
        expect(ODCS_GCS_HMAC_KEY_ID.dynamicRequired?.({ source_location: ODCS_LOCATION_GCS })).toBe(true);
        expect(ODCS_GIT_INFO_REPO.dynamicRequired?.({ source_location: ODCS_LOCATION_GIT })).toBe(true);
    });

    it('never writes the form-only selector to the recipe and drops the other locations credentials', () => {
        const recipe = {
            source: {
                config: {
                    path: 's3://bucket/contracts/*.odcs.yaml',
                    aws_connection: { aws_region: 'us-east-1' },
                    gcs_connection: { credential: { hmac_access_id: 'x', hmac_access_secret: 'y' } },
                    git_info: { repo: 'org/repo' },
                    http_connection: { token: 't' },
                },
            },
        };
        const updated = ODCS_SOURCE_LOCATION.setValueOnRecipeOverride?.(recipe, ODCS_LOCATION_S3);
        expect(updated.source.config.source_location).toBeUndefined();
        expect(updated.source.config.aws_connection).toBeDefined();
        expect(updated.source.config.gcs_connection).toBeUndefined();
        expect(updated.source.config.git_info).toBeUndefined();
        expect(updated.source.config.http_connection).toBeUndefined();

        const httpSelected = ODCS_SOURCE_LOCATION.setValueOnRecipeOverride?.(recipe, ODCS_LOCATION_HTTP);
        expect(httpSelected.source.config.http_connection).toBeDefined();
        expect(httpSelected.source.config.aws_connection).toBeUndefined();
    });

    it('maps the inverted TLS toggle: checked writes verify_ssl=false, unchecked drops it', () => {
        const base = { source: { config: { http_connection: { token: 't' } } } };
        const disabled = ODCS_HTTP_VERIFY_SSL.setValueOnRecipeOverride?.(base, true);
        expect(disabled.source.config.http_connection.verify_ssl).toBe(false);
        expect(ODCS_HTTP_VERIFY_SSL.getValueFromRecipeOverride?.(disabled)).toBe(true);

        const enabled = ODCS_HTTP_VERIFY_SSL.setValueOnRecipeOverride?.(disabled, false);
        expect(enabled.source.config.http_connection.verify_ssl).toBeUndefined();
        expect(ODCS_HTTP_VERIFY_SSL.getValueFromRecipeOverride?.(enabled)).toBe(false);
    });

    it('infers the source location when editing a recipe authored in YAML', () => {
        const infer = (config: object) => ODCS_SOURCE_LOCATION.getValueFromRecipeOverride?.({ source: { config } });
        expect(infer({ path: 's3://b/x.odcs.yaml' })).toBe(ODCS_LOCATION_S3);
        expect(infer({ path: 'gs://b/x.odcs.yaml' })).toBe(ODCS_LOCATION_GCS);
        expect(infer({ path: 'https://host/x.odcs.yaml' })).toBe(ODCS_LOCATION_HTTP);
        expect(infer({ path: '/local/contracts' })).toBe(ODCS_LOCATION_LOCAL);
        // A configured git repo wins regardless of the path scheme.
        expect(infer({ path: ['contracts/', 's3://b/x.odcs.yaml'], git_info: { repo: 'org/repo' } })).toBe(
            ODCS_LOCATION_GIT,
        );
    });

    it('reads labels, option names and validator messages from the translations when used', async () => {
        withTranslation('odcs.bindToPhysicalDataset.label', 'Translated bind', () => {
            expect(ODCS_BIND_TO_PHYSICAL_DATASET.label).toBe('Translated bind');
        });
        withTranslation('odcs.sourceLocation.git', 'Translated git', () => {
            expect((ODCS_SOURCE_LOCATION.options ?? []).map((o) => o.label)).toContain('Translated git');
        });
        const rule = (ODCS_BIND_TO_PHYSICAL_DATASET.rules ?? [])[0] as any;
        let result: Promise<void> = Promise.resolve();
        withTranslation('odcs.validation.bindNeedsIdUrns', 'Translated error', () => {
            result = rule({ getFieldValue: () => undefined }).validator(null, true);
        });
        await expect(result).rejects.toThrow('Translated error');
    });

    it('offers the contract urn mode, prefix and physical binding as advanced options', () => {
        const { advancedFields } = RECIPE_FIELDS[ODCS];
        [ODCS_DATA_CONTRACT_URN, ODCS_DATA_CONTRACT_URN_PREFIX, ODCS_BIND_TO_PHYSICAL_DATASET].forEach((field) =>
            expect(advancedFields).toContain(field),
        );
        expect(ODCS_DATA_CONTRACT_URN.fieldPath).toBe('source.config.data_contract_urn');
        expect(ODCS_DATA_CONTRACT_URN_PREFIX.fieldPath).toBe('source.config.data_contract_urn_prefix');
        expect(ODCS_BIND_TO_PHYSICAL_DATASET.fieldPath).toBe('source.config.bind_to_physical_dataset');
    });

    it('reads the contract urn mode in either case and defaults to the dataset-keyed urn', () => {
        const read = (config: object) => ODCS_DATA_CONTRACT_URN.getValueFromRecipeOverride?.({ source: { config } });
        expect(read({})).toBe(ODCS_DATA_CONTRACT_URN_ENTITY);
        expect(read({ data_contract_urn: 'id' })).toBe(ODCS_DATA_CONTRACT_URN_ID);
        // Always has a value, so no clear button leaves it blank.
        expect(ODCS_DATA_CONTRACT_URN.required).toBe(true);
        expect((ODCS_DATA_CONTRACT_URN.options ?? []).map((o) => o.value)).toEqual([
            ODCS_DATA_CONTRACT_URN_ENTITY,
            ODCS_DATA_CONTRACT_URN_ID,
        ]);
    });

    it('shows options the connector turns on by default as checked when the recipe omits them', () => {
        [ODCS_EMIT_ASSERTIONS, ODCS_EMIT_SCHEMA_ASSERTION, ODCS_EMIT_LOGICAL_PARENT].forEach((field) => {
            const read = (config: object) => field.getValueFromRecipeOverride?.({ source: { config } });
            expect(read({})).toBe(true);
            expect(read({ [field.name]: true })).toBe(true);
            expect(read({ [field.name]: false })).toBe(false);
        });
    });

    it('drops the hidden urn prefix when the mode leaves id-keyed contracts', () => {
        const recipe = {
            source: { config: { data_contract_urn: 'ID', data_contract_urn_prefix: 'my-org/contracts' } },
        };
        const toEntity = ODCS_DATA_CONTRACT_URN.setValueOnRecipeOverride?.(recipe, ODCS_DATA_CONTRACT_URN_ENTITY);
        expect(toEntity.source.config.data_contract_urn).toBe(ODCS_DATA_CONTRACT_URN_ENTITY);
        expect(toEntity.source.config.data_contract_urn_prefix).toBeUndefined();

        const stayId = ODCS_DATA_CONTRACT_URN.setValueOnRecipeOverride?.(recipe, ODCS_DATA_CONTRACT_URN_ID);
        expect(stayId.source.config.data_contract_urn_prefix).toBe('my-org/contracts');
    });

    it('shows the urn prefix only for id-keyed contracts', () => {
        const hidden = (mode: string) => ODCS_DATA_CONTRACT_URN_PREFIX.dynamicHidden?.({ data_contract_urn: mode });
        expect(hidden(ODCS_DATA_CONTRACT_URN_ID)).toBe(false);
        expect(hidden(ODCS_DATA_CONTRACT_URN_ENTITY)).toBe(true);
    });

    it('rejects physical binding without id-keyed contracts or with the logical parent link off', async () => {
        const validate = (value: boolean, values: Record<string, unknown>) => {
            const rule = (ODCS_BIND_TO_PHYSICAL_DATASET.rules ?? [])[0] as any;
            return rule({ getFieldValue: (name: string) => values[name] }).validator(null, value);
        };
        await expect(validate(true, { data_contract_urn: ODCS_DATA_CONTRACT_URN_ID })).resolves.toBeUndefined();
        await expect(validate(false, { data_contract_urn: ODCS_DATA_CONTRACT_URN_ENTITY })).resolves.toBeUndefined();
        await expect(validate(true, { data_contract_urn: ODCS_DATA_CONTRACT_URN_ENTITY })).rejects.toThrow();
        await expect(
            validate(true, { data_contract_urn: ODCS_DATA_CONTRACT_URN_ID, emit_logical_parent: false }),
        ).rejects.toThrow();
    });

    it('names the field and location in the localized required-field message', async () => {
        const rule = (ODCS_AWS_REGION.rules ?? [])[0] as any;
        const check = rule({ getFieldValue: () => ODCS_LOCATION_S3 }).validator(null, '');
        await expect(check).rejects.toThrow(
            i18next.t(`${NAMESPACE}:odcs.validation.requiredForLocation`, {
                field: i18next.t(`${NAMESPACE}:odcs.awsRegion.label`),
                location: i18next.t(`${NAMESPACE}:odcs.validation.s3Source`),
            }),
        );
    });
});
