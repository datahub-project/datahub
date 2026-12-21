import i18next from 'i18next';

import {
    FieldType,
    FilterRecipeField,
    FilterRule,
    RecipeField,
    setListValuesOnRecipe,
} from '@app/ingestV2/source/builder/RecipeForm/common';

export const SHAREPOINT_MODE: RecipeField = {
    name: 'mode',
    get label() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.mode.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.mode.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.mode.tooltip');
    },
    type: FieldType.SELECT,
    fieldPath: 'source.config.mode',
    get options() {
        return [
            { label: i18next.t('ingestion.sourceBuilder:sharepoint.mode.dataLake'), value: 'data_lake' },
            { label: i18next.t('ingestion.sourceBuilder:sharepoint.mode.document'), value: 'document' },
            { label: i18next.t('ingestion.sourceBuilder:sharepoint.mode.both'), value: 'both' },
        ];
    },
    get rules() {
        return [{ required: true, message: i18next.t('ingestion.sourceBuilder:sharepoint.mode.required') }];
    },
    required: true,
};

export const SHAREPOINT_TENANT_ID: RecipeField = {
    name: 'tenant_id',
    get label() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.tenantId.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.tenantId.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: 'source.config.auth.tenant_id',
    placeholder: '00000000-0000-0000-0000-000000000000',
    required: true,
    rules: null,
};

export const SHAREPOINT_CLIENT_ID: RecipeField = {
    name: 'client_id',
    get label() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.clientId.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.clientId.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: 'source.config.auth.client_id',
    placeholder: '00000000-0000-0000-0000-000000000000',
    required: true,
    rules: null,
};

export const SHAREPOINT_CLIENT_SECRET: RecipeField = {
    name: 'client_secret',
    get label() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.clientSecret.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.clientSecret.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.clientSecret.tooltip');
    },
    type: FieldType.SECRET,
    fieldPath: 'source.config.auth.client_secret',
    placeholder: 'client secret',
    required: true,
    rules: null,
};

export const SHAREPOINT_HOSTNAME: RecipeField = {
    name: 'hostname',
    get label() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.hostname.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.hostname.tooltip');
    },
    type: FieldType.TEXT,
    fieldPath: 'source.config.site.hostname',
    placeholder: 'myorg.sharepoint.com',
    required: true,
    get rules() {
        return [{ required: true, message: i18next.t('ingestion.sourceBuilder:sharepoint.hostname.required') }];
    },
};

const sitePathsFieldPath = 'source.config.site.site_paths';
export const SHAREPOINT_SITE_PATHS: RecipeField = {
    name: 'site_paths',
    get label() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sitePaths.label');
    },
    get helper() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sitePaths.helper');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sitePaths.tooltip');
    },
    type: FieldType.LIST,
    fieldPath: sitePathsFieldPath,
    placeholder: '/sites/Engineering',
    get buttonLabel() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sites.addSite');
    },
    rules: null,
    required: false,
    setValueOnRecipeOverride: (recipe: any, values: string[]) =>
        setListValuesOnRecipe(recipe, values, sitePathsFieldPath),
};

const siteAllowFieldPath = 'source.config.site.site_pattern.allow';
export const SHAREPOINT_SITE_ALLOW: FilterRecipeField = {
    name: 'site_pattern.allow',
    get label() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.siteAllow.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.siteAllow.tooltip');
    },
    type: FieldType.LIST,
    fieldPath: siteAllowFieldPath,
    placeholder: '/sites/Engineering',
    get buttonLabel() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sites.addSite');
    },
    rules: null,
    get section() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sites.section');
    },
    get filteringResource() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sites.resource');
    },
    rule: FilterRule.INCLUDE,
    setValueOnRecipeOverride: (recipe: any, values: string[]) =>
        setListValuesOnRecipe(recipe, values, siteAllowFieldPath),
};

const siteDenyFieldPath = 'source.config.site.site_pattern.deny';
export const SHAREPOINT_SITE_DENY: FilterRecipeField = {
    name: 'site_pattern.deny',
    get label() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.siteDeny.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.siteDeny.tooltip');
    },
    type: FieldType.LIST,
    fieldPath: siteDenyFieldPath,
    placeholder: '/sites/Archive',
    get buttonLabel() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sites.addSite');
    },
    rules: null,
    get section() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sites.section');
    },
    get filteringResource() {
        return i18next.t('ingestion.sourceBuilder:sharepoint.sites.resource');
    },
    rule: FilterRule.EXCLUDE,
    setValueOnRecipeOverride: (recipe: any, values: string[]) =>
        setListValuesOnRecipe(recipe, values, siteDenyFieldPath),
};
