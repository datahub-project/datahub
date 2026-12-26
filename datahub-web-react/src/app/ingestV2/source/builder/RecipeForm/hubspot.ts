import i18next from 'i18next';

import { FieldType, FilterRecipeField, FilterRule, RecipeField } from '@app/ingestV2/source/builder/RecipeForm/common';

export const HUBSPOT_ACCESS_TOKEN: RecipeField = {
    name: 'access_token',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.accessToken.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.accessToken.tooltip');
    },
    type: FieldType.SECRET,
    fieldPath: 'source.config.access_token',
    placeholder: 'pat-na1-...',
    required: true,
    rules: null,
};

export const HUBSPOT_OBJECT_ALLOW: FilterRecipeField = {
    name: 'object_pattern.allow',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.objectAllow.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.objectAllow.tooltip');
    },
    type: FieldType.LIST,
    get buttonLabel() {
        return i18next.t('ingestion.sourceBuilder:buttons.addPattern');
    },
    fieldPath: 'source.config.object_pattern.allow',
    rules: null,
    rule: FilterRule.INCLUDE,
    get filteringResource() {
        return i18next.t('ingestion.sourceBuilder:hubspot.objects.resource');
    },
    get section() {
        return i18next.t('ingestion.sourceBuilder:hubspot.objects.section');
    },
    placeholder: 'contacts',
};

export const HUBSPOT_OBJECT_DENY: FilterRecipeField = {
    name: 'object_pattern.deny',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.objectDeny.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.objectDeny.tooltip');
    },
    type: FieldType.LIST,
    get buttonLabel() {
        return i18next.t('ingestion.sourceBuilder:buttons.addPattern');
    },
    fieldPath: 'source.config.object_pattern.deny',
    rules: null,
    rule: FilterRule.EXCLUDE,
    get filteringResource() {
        return i18next.t('ingestion.sourceBuilder:hubspot.objects.resource');
    },
    get section() {
        return i18next.t('ingestion.sourceBuilder:hubspot.objects.section');
    },
    placeholder: 'tickets',
};

export const HUBSPOT_INCLUDE_LISTS: RecipeField = {
    name: 'include_lists',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeLists.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeLists.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.include_lists',
    rules: null,
};

export const HUBSPOT_INCLUDE_FORMS: RecipeField = {
    name: 'include_forms',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeForms.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeForms.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.include_forms',
    rules: null,
};

export const HUBSPOT_INCLUDE_WORKFLOWS: RecipeField = {
    name: 'include_workflows',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeWorkflows.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeWorkflows.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.include_workflows',
    rules: null,
};

export const HUBSPOT_INCLUDE_HUBDB: RecipeField = {
    name: 'include_hubdb',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeHubDb.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeHubDb.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.include_hubdb',
    rules: null,
};

export const HUBSPOT_INCLUDE_REPORTS: RecipeField = {
    name: 'include_reports',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeReports.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeReports.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.include_reports',
    rules: null,
};

export const HUBSPOT_INCLUDE_USERS_AND_TEAMS: RecipeField = {
    name: 'include_users_and_teams',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeUsersAndTeams.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.includeUsersAndTeams.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.include_users_and_teams',
    rules: null,
};

export const HUBSPOT_PROFILING_ENABLED: RecipeField = {
    name: 'profiling.enabled',
    get label() {
        return i18next.t('ingestion.sourceBuilder:hubspot.profiling.label');
    },
    get tooltip() {
        return i18next.t('ingestion.sourceBuilder:hubspot.profiling.tooltip');
    },
    type: FieldType.BOOLEAN,
    fieldPath: 'source.config.profiling.enabled',
    rules: null,
};
