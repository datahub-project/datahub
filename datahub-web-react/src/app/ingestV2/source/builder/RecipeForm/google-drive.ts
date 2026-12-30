import { HardDrives } from '@phosphor-icons/react/dist/csr/HardDrives';
import get from 'lodash/get';

import {
    FieldType,
    FieldsValues,
    FilterRecipeField,
    FilterRule,
    RecipeField,
    setListValuesOnRecipe,
} from '@app/ingestV2/source/builder/RecipeForm/common';

const CLIENT_EMAIL = 'credential.client_email';
const PRIVATE_KEY = 'credential.private_key';
const PRIVATE_KEY_ID = 'credential.private_key_id';
const CLIENT_ID = 'credential.client_id';
const DELEGATED_USER = 'delegated_user';
const RECURSIVE = 'recursive';

// The key can be left out entirely (Application Default Credentials), but a partial key
// is always invalid, and delegation needs one.
const needsServiceAccountKey = (values: FieldsValues) =>
    [CLIENT_EMAIL, PRIVATE_KEY, PRIVATE_KEY_ID, CLIENT_ID, DELEGATED_USER].some((name) => !!get(values, name));

export const GOOGLE_DRIVE_KEY_FILE: RecipeField = {
    name: 'gcp_key_file',
    label: 'Service Account Key',
    tooltip: "Your service account's JSON key file.",
    helper: 'Drop the JSON key to fill in the four fields below. The private key is saved as a DataHub secret.',
    type: FieldType.GCP_KEY_FILE,
    fieldPath: 'source.config.credential',
    // Only fills in other fields; it has no value of its own.
    getValueFromRecipeOverride: () => undefined,
    rules: null,
};

const rootFoldersFieldPath = 'source.config.root_folder_ids';
export const GOOGLE_DRIVE_ROOT_FOLDERS: RecipeField = {
    name: 'root_folder_ids',
    label: 'Folders',
    tooltip: 'Google Drive folders or shared drives to ingest, each as a URL or an ID.',
    helper: 'Share each folder with the service account email as a Viewer. DataHub does not copy Drive permissions: anyone who can view a document in DataHub can read its text.',
    type: FieldType.LIST,
    buttonLabel: 'Add folder',
    browse: {
        command: 'browse_roots',
        buttonLabel: 'Browse folders',
        emptyMessage:
            'No folders are shared with this account yet. In Google Drive, share a folder with the service account email as a Viewer, then try again.',
        types: { shared_drive: { label: 'Shared drive', icon: HardDrives } },
        includesChildren: (values) => values[RECURSIVE] !== false,
        getValue: (id) => `https://drive.google.com/drive/folders/${id}`,
    },
    fieldPath: rootFoldersFieldPath,
    placeholder: 'https://drive.google.com/drive/folders/...',
    // Required rules on a list item do not run when the list is empty, so the list validates itself.
    rules: [
        {
            validator(_: unknown, value: string[] | undefined) {
                if (value?.some((folder) => folder?.trim())) return Promise.resolve();
                return Promise.reject(new Error('Folders is required'));
            },
        },
    ],
    required: true,
    setValueOnRecipeOverride: (recipe: any, values: string[]) =>
        setListValuesOnRecipe(recipe, values, rootFoldersFieldPath),
};

export const GOOGLE_DRIVE_CLIENT_EMAIL: RecipeField = {
    name: CLIENT_EMAIL,
    label: 'Service Account Email',
    tooltip: "The client_email in your service account's JSON key.",
    helper: 'Leave the service account fields empty to use Application Default Credentials.',
    type: FieldType.TEXT,
    fieldPath: `source.config.${CLIENT_EMAIL}`,
    placeholder: 'datahub@my-project.iam.gserviceaccount.com',
    rules: null,
    dynamicRequired: needsServiceAccountKey,
};

export const GOOGLE_DRIVE_PRIVATE_KEY: RecipeField = {
    name: PRIVATE_KEY,
    label: 'Private Key',
    tooltip: "The private_key in your service account's JSON key.",
    type: FieldType.SECRET,
    fieldPath: `source.config.${PRIVATE_KEY}`,
    placeholder: '-----BEGIN PRIVATE KEY-----....\n-----END PRIVATE KEY-----',
    rules: null,
    dynamicRequired: needsServiceAccountKey,
};

export const GOOGLE_DRIVE_PRIVATE_KEY_ID: RecipeField = {
    name: PRIVATE_KEY_ID,
    label: 'Private Key ID',
    tooltip: "The private_key_id in your service account's JSON key.",
    type: FieldType.TEXT,
    fieldPath: `source.config.${PRIVATE_KEY_ID}`,
    placeholder: 'd0121d0000882411234e11166c6aaa23ed5d74e0',
    rules: null,
    dynamicRequired: needsServiceAccountKey,
};

export const GOOGLE_DRIVE_CLIENT_ID: RecipeField = {
    name: CLIENT_ID,
    label: 'Client ID',
    tooltip: "The client_id in your service account's JSON key.",
    type: FieldType.TEXT,
    fieldPath: `source.config.${CLIENT_ID}`,
    placeholder: '123456789098765432101',
    rules: null,
    dynamicRequired: needsServiceAccountKey,
};

export const GOOGLE_DRIVE_DELEGATED_USER: RecipeField = {
    name: DELEGATED_USER,
    label: 'Impersonated User',
    tooltip:
        'Optional. Sharing folders with the service account is safer. Set this only if your admin set up domain-wide delegation: DataHub then reads Drive as this Google Workspace user.',
    type: FieldType.TEXT,
    fieldPath: `source.config.${DELEGATED_USER}`,
    placeholder: 'user@example.com',
    rules: null,
};

function createPatternField(
    config: 'folder_pattern' | 'document_pattern',
    rule: FilterRule,
    field: Pick<FilterRecipeField, 'tooltip' | 'placeholder' | 'section' | 'filteringResource'>,
): FilterRecipeField {
    const name = `${config}.${rule === FilterRule.INCLUDE ? 'allow' : 'deny'}`;
    const fieldPath = `source.config.${name}`;
    return {
        ...field,
        name,
        label: rule === FilterRule.INCLUDE ? 'Include' : 'Exclude',
        type: FieldType.LIST,
        buttonLabel: 'Add pattern',
        fieldPath,
        rules: null,
        rule,
        setValueOnRecipeOverride: (recipe: any, values: string[]) => setListValuesOnRecipe(recipe, values, fieldPath),
    };
}

const FOLDER_FILTER = { section: 'Folders', filteringResource: 'Folder', placeholder: '^Root/Engineering/Archive$' };
const DOCUMENT_FILTER = { section: 'Google Docs', filteringResource: 'Google Doc', placeholder: '^Draft.*' };

export const GOOGLE_DRIVE_FOLDER_ALLOW = createPatternField('folder_pattern', FilterRule.INCLUDE, {
    ...FOLDER_FILTER,
    tooltip:
        "Only include subfolders whose path, starting with the root's name, matches one of these regex patterns. A folder is reached only if its parent folders match too.",
});

export const GOOGLE_DRIVE_FOLDER_DENY = createPatternField('folder_pattern', FilterRule.EXCLUDE, {
    ...FOLDER_FILTER,
    tooltip: 'Skip folders whose path matches one of these regex patterns, with everything beneath them.',
});

export const GOOGLE_DRIVE_DOCUMENT_ALLOW = createPatternField('document_pattern', FilterRule.INCLUDE, {
    ...DOCUMENT_FILTER,
    tooltip: 'Only include Google Docs whose title matches one of these regex patterns.',
});

export const GOOGLE_DRIVE_DOCUMENT_DENY = createPatternField('document_pattern', FilterRule.EXCLUDE, {
    ...DOCUMENT_FILTER,
    tooltip: 'Skip Google Docs whose title matches one of these regex patterns.',
});

// Both options are on in the connector when the recipe leaves them out.
function createDefaultOnField(name: string, label: string, tooltip: string): RecipeField {
    const fieldPath = `source.config.${name}`;
    return {
        name,
        label,
        tooltip,
        type: FieldType.BOOLEAN,
        fieldPath,
        rules: null,
        getValueFromRecipeOverride: (recipe) => get(recipe, fieldPath) ?? true,
    };
}

export const GOOGLE_DRIVE_RECURSIVE = createDefaultOnField(
    RECURSIVE,
    'Include Subfolders',
    'Ingest Google Docs in subfolders too, not only those directly inside the folders above.',
);

export const GOOGLE_DRIVE_EXTRACT_OWNERS = createDefaultOnField(
    'extract_owners',
    'Extract Owners',
    'Add Google Drive file owners as owners in DataHub. Files in shared drives have no owners.',
);
