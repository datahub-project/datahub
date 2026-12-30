import { MockedProvider } from '@apollo/client/testing';
import { LegacyForm as Form } from '@components';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import React, { useState } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import YAML from 'yamljs';

import { GOOGLE_DRIVE_SOURCE } from '@app/ingestV2/source/builder/constants';
import RecipeForm from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/RecipeForm';
import { MultiStepSourceBuilderState } from '@app/ingestV2/source/multiStepBuilder/types';
import CustomThemeProvider from '@src/CustomThemeProvider';
import { mockVisibilityObserver } from '@utils/test-utils/mockVisibilityObserver';

const { createSecret, secrets, privileges } = vi.hoisted(() => ({
    createSecret: vi.fn(),
    secrets: [] as { name: string }[],
    privileges: { manageSecrets: true },
}));

vi.mock('@graphql/ingestion.generated', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useCreateSecretMutation: () => [createSecret],
}));
vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/SecretField/useSecrets',
    () => ({
        useSecrets: () => ({
            secrets,
            refetchSecrets: () => Promise.resolve({ data: { listSecrets: { secrets } } }),
        }),
    }),
);
vi.mock('@app/context/useUserContext', () => ({ useUserContext: () => ({ platformPrivileges: privileges }) }));
vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/components/FormHeader',
    () => ({ FormHeader: () => null }),
);
vi.mock('@app/ingestV2/shared/hooks/useCapabilitySummary', () => ({
    useCapabilitySummary: () => ({ getConnectorsWithTestConnection: () => new Set<string>() }),
}));
vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/sections/filtersSection/FiltersSection',
    () => ({ FiltersSection: () => null }),
);

const RECIPE = `source:
    type: google-drive
    config:
        root_folder_ids:
            - my-folder-id
`;
const KEY = {
    type: 'service_account',
    project_id: 'my-project',
    private_key_id: 'abc123',
    private_key: 'line-1\nline-2\n',
    client_email: 'datahub@my-project.iam.gserviceaccount.com',
    client_id: '1234',
};

let stagedRecipe = RECIPE;

function Harness() {
    const [form] = Form.useForm();
    const [recipe, setRecipe] = useState(RECIPE);
    return (
        <MockedProvider>
            <CustomThemeProvider>
                <RecipeForm
                    state={{ type: GOOGLE_DRIVE_SOURCE } as MultiStepSourceBuilderState}
                    displayRecipe={recipe}
                    form={form}
                    runFormValidation={() => {
                        form.validateFields().catch(() => undefined);
                    }}
                    setStagedRecipe={(value) => {
                        stagedRecipe = value;
                        setRecipe(value);
                    }}
                />
            </CustomThemeProvider>
        </MockedProvider>
    );
}

function dropFile(content: string) {
    const file = new File([content], 'key.json', { type: 'application/json' });
    // jsdom's File has no text().
    Object.defineProperty(file, 'text', { value: () => Promise.resolve(content) });
    fireEvent.change(screen.getByTestId('gcp-key-file-input'), { target: { files: [file] } });
}

const stagedConfig = () => YAML.parse(stagedRecipe).source.config;

describe('GcpKeyFileField', () => {
    beforeEach(() => {
        mockVisibilityObserver();
        stagedRecipe = RECIPE;
        secrets.length = 0;
        privileges.manageSecrets = true;
        createSecret.mockReset().mockResolvedValue({});
    });

    it('fills in all credential fields and keeps the private key out of the recipe', async () => {
        render(<Harness />);
        dropFile(JSON.stringify(KEY));

        expect(await screen.findByText(`Key added for ${KEY.client_email}.`)).toBeInTheDocument();
        expect(stagedConfig()).toEqual({
            root_folder_ids: ['my-folder-id'],
            credential: {
                client_email: KEY.client_email,
                // eslint-disable-next-line no-template-curly-in-string
                private_key: '${GCP_KEY_abc123}',
                private_key_id: 'abc123',
                client_id: '1234',
            },
        });
        expect(stagedRecipe).not.toContain('line-1');
        expect(screen.getByDisplayValue(KEY.client_email)).toBeInTheDocument();
        expect(createSecret.mock.calls[0][0].variables.input).toMatchObject({
            name: 'GCP_KEY_abc123',
            value: 'line-1\\nline-2\\n',
        });
    });

    it('reuses the secret when the same key was added before', async () => {
        secrets.push({ name: 'GCP_KEY_abc123' });
        render(<Harness />);
        dropFile(JSON.stringify(KEY));

        await screen.findByText(`Key added for ${KEY.client_email}.`);
        expect(createSecret).not.toHaveBeenCalled();
        expect(stagedConfig().credential.client_id).toBe('1234');
    });

    it('keeps edits made while the secret is being saved', async () => {
        let finishSaving: (value: object) => void = () => undefined;
        createSecret.mockReturnValue(
            new Promise((resolve) => {
                finishSaving = resolve;
            }),
        );
        render(<Harness />);
        dropFile(JSON.stringify(KEY));
        await waitFor(() => expect(createSecret).toHaveBeenCalled());
        fireEvent.change(screen.getByDisplayValue('my-folder-id'), { target: { value: 'other-folder-id' } });
        finishSaving({});

        await screen.findByText(`Key added for ${KEY.client_email}.`);
        expect(stagedConfig().root_folder_ids).toEqual(['other-folder-id']);
        expect(stagedConfig().credential.client_id).toBe('1234');
    });

    it.each([
        ['a file that is not JSON', 'not json', /isn't a JSON key file/],
        ['an OAuth client file', JSON.stringify({ installed: { client_id: '1' } }), /isn't a service account key/],
        ['a key with a missing field', JSON.stringify({ ...KEY, client_id: undefined }), /missing some fields/],
    ])('rejects %s without saving anything', async (_, content, message) => {
        render(<Harness />);
        dropFile(content);

        expect(await screen.findByText(message)).toBeInTheDocument();
        expect(createSecret).not.toHaveBeenCalled();
        expect(stagedRecipe).toBe(RECIPE);
    });

    it('leaves the recipe alone when the secret cannot be saved', async () => {
        createSecret.mockRejectedValue(new Error('no luck'));
        render(<Harness />);
        dropFile(JSON.stringify(KEY));

        expect(await screen.findByText(/no luck/)).toBeInTheDocument();
        expect(stagedRecipe).toBe(RECIPE);
    });

    it('is hidden from users who cannot create secrets', () => {
        privileges.manageSecrets = false;
        render(<Harness />);
        expect(screen.queryByTestId('gcp-key-file-input')).not.toBeInTheDocument();
    });
});
