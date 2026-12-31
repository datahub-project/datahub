import { LegacyForm as Form, LegacyFormInstance as FormInstance } from '@components';
import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import React, { useState } from 'react';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import YAML from 'yamljs';

import { RECIPE_FIELDS } from '@app/ingestV2/source/builder/RecipeForm/constants';
import {
    SNOWFLAKE_AUTHENTICATION_TYPE,
    SNOWFLAKE_PASSWORD,
    SNOWFLAKE_PRIVATE_KEY,
    SNOWFLAKE_PRIVATE_KEY_PASSWORD,
    SNOWFLAKE_USERNAME,
    SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER,
} from '@app/ingestV2/source/builder/RecipeForm/snowflake';
import { SNOWFLAKE } from '@app/ingestV2/source/conf/snowflake/snowflake';
import RecipeForm from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/RecipeForm';
import { MultiStepSourceBuilderState } from '@app/ingestV2/source/multiStepBuilder/types';
import CustomThemeProvider from '@src/CustomThemeProvider';
import { mockVisibilityObserver } from '@utils/test-utils/mockVisibilityObserver';

vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/components/FormHeader',
    () => ({ FormHeader: () => null }),
);
vi.mock('@app/ingestV2/shared/hooks/useCapabilitySummary', () => ({
    useCapabilitySummary: () => ({ getConnectorsWithTestConnection: () => new Set<string>() }),
}));
vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/sections/SettingsSection',
    () => ({ SettingsSection: () => null }),
);
vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/sections/filtersSection/FiltersSection',
    () => ({ FiltersSection: () => null }),
);
// The secret picker loads secrets over GraphQL; a plain input keeps the field in the form.
vi.mock(
    '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/SecretField/SecretField',
    async () => {
        const { InputField } = await import(
            '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/InputField'
        );
        return { SecretField: InputField };
    },
);

describe('Snowflake authentication type helpers', () => {
    describe('setSnowflakeAuthTypeOnRecipe', () => {
        it('writes KEY_PAIR_AUTHENTICATOR into the recipe when Private Key is selected', () => {
            const recipe = {
                source: {
                    config: {
                        account_id: 'xyz123',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.setValueOnRecipeOverride?.(recipe, 'KEY_PAIR_AUTHENTICATOR');

            expect(result.source.config.authentication_type).toBe('KEY_PAIR_AUTHENTICATOR');
        });

        it('writes DEFAULT_AUTHENTICATOR into the recipe when Username & Password is selected', () => {
            const recipe = {
                source: {
                    config: {
                        account_id: 'xyz123',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.setValueOnRecipeOverride?.(recipe, 'DEFAULT_AUTHENTICATOR');

            expect(result.source.config.authentication_type).toBe('DEFAULT_AUTHENTICATOR');
        });

        it('writes WORKLOAD_IDENTITY_AUTHENTICATOR into the recipe when Workload Identity is selected', () => {
            const recipe = {
                source: {
                    config: {
                        account_id: 'xyz123',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.setValueOnRecipeOverride?.(
                recipe,
                'WORKLOAD_IDENTITY_AUTHENTICATOR',
            );

            expect(result.source.config.authentication_type).toBe('WORKLOAD_IDENTITY_AUTHENTICATOR');
        });

        it('drops password and workload identity provider when switching to key pair authentication', () => {
            const recipe = {
                source: {
                    config: {
                        password: 'secret',
                        workload_identity_provider: 'AWS',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.setValueOnRecipeOverride?.(recipe, 'KEY_PAIR_AUTHENTICATOR');

            expect(result.source.config.authentication_type).toBe('KEY_PAIR_AUTHENTICATOR');
            expect(result.source.config.password).toBeUndefined();
            expect(result.source.config.workload_identity_provider).toBeUndefined();
        });

        it('drops private key credentials and workload identity provider when switching to username/password authentication', () => {
            const recipe = {
                source: {
                    config: {
                        private_key: '-----BEGIN PRIVATE KEY-----...',
                        private_key_password: 'keypass',
                        workload_identity_provider: 'GCP',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.setValueOnRecipeOverride?.(recipe, 'DEFAULT_AUTHENTICATOR');

            expect(result.source.config.authentication_type).toBe('DEFAULT_AUTHENTICATOR');
            expect(result.source.config.private_key).toBeUndefined();
            expect(result.source.config.private_key_password).toBeUndefined();
            expect(result.source.config.workload_identity_provider).toBeUndefined();
        });

        it('drops password, private key, private_key_path, and token credentials when switching to workload identity authentication', () => {
            const recipe = {
                source: {
                    config: {
                        password: 'test_password',
                        private_key: 'dummy-private-key',
                        private_key_path: '/path/to/rsa_key.p8',
                        private_key_password: 'test_password',
                        token: 'oauth-token',
                        workload_identity_provider: 'AZURE',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.setValueOnRecipeOverride?.(
                recipe,
                'WORKLOAD_IDENTITY_AUTHENTICATOR',
            );

            expect(result.source.config.authentication_type).toBe('WORKLOAD_IDENTITY_AUTHENTICATOR');
            expect(result.source.config.password).toBeUndefined();
            expect(result.source.config.private_key).toBeUndefined();
            expect(result.source.config.private_key_path).toBeUndefined();
            expect(result.source.config.private_key_password).toBeUndefined();
            expect(result.source.config.token).toBeUndefined();
            expect(result.source.config.workload_identity_provider).toBe('AZURE');
        });

        it('drops all auth-specific fields for an unknown or undefined authentication type', () => {
            const recipe = {
                source: {
                    config: {
                        password: 'test_password',
                        private_key: 'dummy-private-key',
                        private_key_password: 'test_password',
                        workload_identity_provider: 'AWS',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.setValueOnRecipeOverride?.(recipe, undefined);

            expect(result.source.config.password).toBeUndefined();
            expect(result.source.config.private_key).toBeUndefined();
            expect(result.source.config.private_key_password).toBeUndefined();
            expect(result.source.config.workload_identity_provider).toBeUndefined();
        });

        it('preserves unrelated config fields', () => {
            const recipe = {
                source: {
                    config: {
                        account_id: 'xyz123',
                        warehouse: 'COMPUTE_WH',
                        username: 'snowflake',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.setValueOnRecipeOverride?.(recipe, 'KEY_PAIR_AUTHENTICATOR');

            expect(result.source.config.account_id).toBe('xyz123');
            expect(result.source.config.warehouse).toBe('COMPUTE_WH');
            expect(result.source.config.username).toBe('snowflake');
        });
    });

    describe('getSnowflakeAuthTypeFromRecipe', () => {
        it('infers DEFAULT_AUTHENTICATOR when only a password is set', () => {
            const recipe = {
                source: {
                    config: {
                        password: 'secret',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.getValueFromRecipeOverride?.(recipe);

            expect(result).toBe('DEFAULT_AUTHENTICATOR');
        });

        it('defaults to KEY_PAIR_AUTHENTICATOR for a new (empty) recipe', () => {
            const recipe = { source: { config: {} } };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.getValueFromRecipeOverride?.(recipe);

            expect(result).toBe('KEY_PAIR_AUTHENTICATOR');
        });

        it('returns KEY_PAIR_AUTHENTICATOR when a private key is set', () => {
            const recipe = {
                source: {
                    config: {
                        private_key: '-----BEGIN PRIVATE KEY-----...',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.getValueFromRecipeOverride?.(recipe);

            expect(result).toBe('KEY_PAIR_AUTHENTICATOR');
        });

        it('returns the explicit authentication_type when set', () => {
            const recipe = {
                source: {
                    config: {
                        authentication_type: 'DEFAULT_AUTHENTICATOR',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.getValueFromRecipeOverride?.(recipe);

            expect(result).toBe('DEFAULT_AUTHENTICATOR');
        });

        it('returns WORKLOAD_IDENTITY_AUTHENTICATOR when explicitly set', () => {
            const recipe = {
                source: {
                    config: {
                        authentication_type: 'WORKLOAD_IDENTITY_AUTHENTICATOR',
                        workload_identity_provider: 'AWS',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.getValueFromRecipeOverride?.(recipe);

            expect(result).toBe('WORKLOAD_IDENTITY_AUTHENTICATOR');
        });

        it('honors explicit KEY_PAIR_AUTHENTICATOR even when a stale password is present', () => {
            const recipe = {
                source: {
                    config: {
                        authentication_type: 'KEY_PAIR_AUTHENTICATOR',
                        password: 'test_password',
                    },
                },
            };
            const result = SNOWFLAKE_AUTHENTICATION_TYPE.getValueFromRecipeOverride?.(recipe);

            expect(result).toBe('KEY_PAIR_AUTHENTICATOR');
        });
    });

    describe('workload identity provider field', () => {
        it('is registered on the Snowflake form with AWS, AZURE and GCP options', () => {
            expect(RECIPE_FIELDS[SNOWFLAKE].fields).toContain(SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER);
            expect(SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER.options?.map((o) => o.value)).toEqual(['AWS', 'AZURE', 'GCP']);
        });

        it('normalizes lowercase provider values read from existing YAML recipes', () => {
            const recipe = {
                source: {
                    config: {
                        authentication_type: 'WORKLOAD_IDENTITY_AUTHENTICATOR',
                        workload_identity_provider: 'aws',
                    },
                },
            };

            expect(SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER.getValueFromRecipeOverride?.(recipe)).toBe('AWS');
        });
    });
});

describe('Snowflake credential field visibility and requirements', () => {
    it('shows private key fields, hides password and provider, and requires username for KEY_PAIR_AUTHENTICATOR', () => {
        const values = { authentication_type: 'KEY_PAIR_AUTHENTICATOR' };

        expect(SNOWFLAKE_PASSWORD.dynamicHidden?.(values)).toBe(true);
        expect(SNOWFLAKE_PRIVATE_KEY.dynamicHidden?.(values)).toBe(false);
        expect(SNOWFLAKE_PRIVATE_KEY_PASSWORD.dynamicHidden?.(values)).toBe(false);
        expect(SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER.dynamicHidden?.(values)).toBe(true);
        expect(SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER.dynamicRequired?.(values)).toBe(false);
        expect(SNOWFLAKE_USERNAME.dynamicRequired?.(values)).toBe(true);
    });

    it('shows password, hides private key fields and provider, and requires username for DEFAULT_AUTHENTICATOR', () => {
        const values = { authentication_type: 'DEFAULT_AUTHENTICATOR' };

        expect(SNOWFLAKE_PASSWORD.dynamicHidden?.(values)).toBe(false);
        expect(SNOWFLAKE_PRIVATE_KEY.dynamicHidden?.(values)).toBe(true);
        expect(SNOWFLAKE_PRIVATE_KEY_PASSWORD.dynamicHidden?.(values)).toBe(true);
        expect(SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER.dynamicHidden?.(values)).toBe(true);
        expect(SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER.dynamicRequired?.(values)).toBe(false);
        expect(SNOWFLAKE_USERNAME.dynamicRequired?.(values)).toBe(true);
    });

    it('shows required provider, hides password and private key fields, and makes username optional for WORKLOAD_IDENTITY_AUTHENTICATOR', () => {
        const values = { authentication_type: 'WORKLOAD_IDENTITY_AUTHENTICATOR' };

        expect(SNOWFLAKE_PASSWORD.dynamicHidden?.(values)).toBe(true);
        expect(SNOWFLAKE_PRIVATE_KEY.dynamicHidden?.(values)).toBe(true);
        expect(SNOWFLAKE_PRIVATE_KEY_PASSWORD.dynamicHidden?.(values)).toBe(true);
        expect(SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER.dynamicHidden?.(values)).toBe(false);
        expect(SNOWFLAKE_WORKLOAD_IDENTITY_PROVIDER.dynamicRequired?.(values)).toBe(true);
        expect(SNOWFLAKE_USERNAME.dynamicRequired?.(values)).toBe(false);
    });
});

const DEFAULT_SNOWFLAKE_RECIPE = `source:
    type: snowflake
    config:
        account_id: null
        authentication_type: KEY_PAIR_AUTHENTICATOR
`;

const WORKLOAD_IDENTITY_YAML_RECIPE = `source:
    type: snowflake
    config:
        account_id: myorg-account123
        warehouse: COMPUTE_WH
        role: datahub_role
        authentication_type: WORKLOAD_IDENTITY_AUTHENTICATOR
        workload_identity_provider: GCP
`;

function renderSnowflakeForm(initialRecipe: string) {
    let stagedRecipe = initialRecipe;
    let formRef: FormInstance<any> | undefined;

    function Harness() {
        const [form] = Form.useForm();
        formRef = form;
        const [recipe, setRecipe] = useState(initialRecipe);
        const setStagedRecipe = (value: string) => {
            stagedRecipe = value;
            setRecipe(value);
        };
        return (
            <CustomThemeProvider>
                <RecipeForm
                    state={{ type: SNOWFLAKE } as MultiStepSourceBuilderState}
                    displayRecipe={recipe}
                    form={form}
                    runFormValidation={() => undefined}
                    setStagedRecipe={setStagedRecipe}
                />
            </CustomThemeProvider>
        );
    }

    const utils = render(<Harness />);
    return {
        ...utils,
        getStagedConfig: () => YAML.parse(stagedRecipe).source.config,
        getForm: () => formRef as FormInstance<any>,
    };
}

async function selectOption(triggerText: string, optionValue: string) {
    fireEvent.click(screen.getAllByText(triggerText)[0]);
    fireEvent.click(await screen.findByTestId(`option-${optionValue}`));
}

describe('Snowflake RecipeForm end-to-end flows', () => {
    beforeEach(() => {
        mockVisibilityObserver();
    });

    it('creates and validates a workload identity source without requiring a username', async () => {
        const { getStagedConfig, getForm } = renderSnowflakeForm(DEFAULT_SNOWFLAKE_RECIPE);

        expect((await screen.findAllByText('Private Key')).length).toBeGreaterThan(0);

        await selectOption('Private Key', 'WORKLOAD_IDENTITY_AUTHENTICATOR');

        await waitFor(() => {
            expect(screen.getByText('Workload Identity Provider')).toBeInTheDocument();
        });
        expect(screen.queryByPlaceholderText('password')).not.toBeInTheDocument();
        expect(screen.queryByPlaceholderText('Leave blank if key is not encrypted')).not.toBeInTheDocument();

        fireEvent.change(screen.getByPlaceholderText('xyz123'), { target: { value: 'myorg-account123' } });
        fireEvent.change(screen.getByPlaceholderText('COMPUTE_WH'), { target: { value: 'COMPUTE_WH' } });
        fireEvent.change(screen.getByPlaceholderText('datahub_role'), { target: { value: 'datahub_role' } });

        // Provider is required before saving
        await expect(getForm().validateFields()).rejects.toThrow();

        await selectOption('Select a cloud provider', 'AWS');

        await waitFor(() => {
            expect(getStagedConfig()).toMatchObject({
                account_id: 'myorg-account123',
                warehouse: 'COMPUTE_WH',
                role: 'datahub_role',
                authentication_type: 'WORKLOAD_IDENTITY_AUTHENTICATOR',
                workload_identity_provider: 'AWS',
            });
        });
        expect(getStagedConfig().username).toBeUndefined();
        expect(getStagedConfig().password).toBeUndefined();
        expect(getStagedConfig().private_key).toBeUndefined();
        expect(getStagedConfig().private_key_password).toBeUndefined();

        await expect(getForm().validateFields()).resolves.toBeDefined();
    });

    it('opens an existing YAML workload identity recipe and keeps its values when saved', async () => {
        const { getStagedConfig, getForm } = renderSnowflakeForm(WORKLOAD_IDENTITY_YAML_RECIPE);

        expect(await screen.findByDisplayValue('myorg-account123')).toBeInTheDocument();
        expect(screen.getByText('Workload Identity')).toBeInTheDocument();
        expect(screen.getByText('GCP')).toBeInTheDocument();
        expect(screen.queryByPlaceholderText('password')).not.toBeInTheDocument();
        expect(screen.queryByPlaceholderText('Leave blank if key is not encrypted')).not.toBeInTheDocument();

        await expect(getForm().validateFields()).resolves.toBeDefined();

        // Editing an unrelated field preserves workload identity settings
        fireEvent.change(screen.getByPlaceholderText('datahub_role'), { target: { value: 'analytics_role' } });

        await waitFor(() => {
            expect(getStagedConfig()).toMatchObject({
                account_id: 'myorg-account123',
                warehouse: 'COMPUTE_WH',
                role: 'analytics_role',
                authentication_type: 'WORKLOAD_IDENTITY_AUTHENTICATOR',
                workload_identity_provider: 'GCP',
            });
        });
    });

    it('opens an existing YAML recipe with a lowercase workload_identity_provider value', async () => {
        const lowercaseRecipe = WORKLOAD_IDENTITY_YAML_RECIPE.replace(
            'workload_identity_provider: GCP',
            'workload_identity_provider: azure',
        );
        const { getForm } = renderSnowflakeForm(lowercaseRecipe);

        expect(await screen.findByText('Azure')).toBeInTheDocument();
        await expect(getForm().validateFields()).resolves.toBeDefined();
    });

    it('clears workload_identity_provider when switching to another authentication type', async () => {
        const { getStagedConfig } = renderSnowflakeForm(WORKLOAD_IDENTITY_YAML_RECIPE);

        expect(await screen.findByText('Workload Identity')).toBeInTheDocument();
        expect(getStagedConfig().workload_identity_provider).toBe('GCP');

        await selectOption('Workload Identity', 'KEY_PAIR_AUTHENTICATOR');

        await waitFor(() => {
            expect(getStagedConfig().authentication_type).toBe('KEY_PAIR_AUTHENTICATOR');
            expect(getStagedConfig().workload_identity_provider).toBeUndefined();
        });
        expect(screen.queryByText('Workload Identity Provider')).not.toBeInTheDocument();
        expect(screen.getByPlaceholderText('Leave blank if key is not encrypted')).toBeInTheDocument();

        await selectOption('Private Key', 'WORKLOAD_IDENTITY_AUTHENTICATOR');
        await selectOption('GCP', 'AWS');
        await waitFor(() => {
            expect(getStagedConfig().workload_identity_provider).toBe('AWS');
        });

        await selectOption('Workload Identity', 'DEFAULT_AUTHENTICATOR');

        await waitFor(() => {
            expect(getStagedConfig().authentication_type).toBe('DEFAULT_AUTHENTICATOR');
            expect(getStagedConfig().workload_identity_provider).toBeUndefined();
        });
        expect(screen.queryByText('Workload Identity Provider')).not.toBeInTheDocument();
        expect(screen.getByPlaceholderText('password')).toBeInTheDocument();
    });

    it('still validates and saves existing Key Pair and Username & Password login types', async () => {
        const { getStagedConfig, getForm } = renderSnowflakeForm(DEFAULT_SNOWFLAKE_RECIPE);

        expect((await screen.findAllByText('Private Key')).length).toBeGreaterThan(0);

        fireEvent.change(screen.getByPlaceholderText('xyz123'), { target: { value: 'myorg-account123' } });
        fireEvent.change(screen.getByPlaceholderText('COMPUTE_WH'), { target: { value: 'COMPUTE_WH' } });
        fireEvent.change(screen.getByPlaceholderText('datahub_role'), { target: { value: 'datahub_role' } });

        // Username and private key are required for Key Pair auth
        await expect(getForm().validateFields()).rejects.toThrow();

        fireEvent.change(screen.getByPlaceholderText('snowflake'), { target: { value: 'svc_datahub' } });
        fireEvent.change(screen.getByPlaceholderText(/BEGIN PRIVATE KEY/), {
            target: { value: 'dummy-private-key' },
        });

        await expect(getForm().validateFields()).resolves.toBeDefined();
        expect(getStagedConfig()).toMatchObject({
            authentication_type: 'KEY_PAIR_AUTHENTICATOR',
            username: 'svc_datahub',
        });
        expect(getStagedConfig().workload_identity_provider).toBeUndefined();

        // Switching to Username & Password clears private key and requires password
        await selectOption('Private Key', 'DEFAULT_AUTHENTICATOR');

        await waitFor(() => {
            expect(getStagedConfig().authentication_type).toBe('DEFAULT_AUTHENTICATOR');
            expect(getStagedConfig().private_key).toBeUndefined();
        });
        await expect(getForm().validateFields()).rejects.toThrow();

        fireEvent.change(screen.getByPlaceholderText('password'), { target: { value: 'test_password' } });

        await expect(getForm().validateFields()).resolves.toBeDefined();
        expect(getStagedConfig()).toMatchObject({
            authentication_type: 'DEFAULT_AUTHENTICATOR',
            username: 'svc_datahub',
            password: 'test_password',
        });
        expect(getStagedConfig().workload_identity_provider).toBeUndefined();
    });
});
