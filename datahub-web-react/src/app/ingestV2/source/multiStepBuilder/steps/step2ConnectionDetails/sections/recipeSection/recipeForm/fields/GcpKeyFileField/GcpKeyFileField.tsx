import { useApolloClient } from '@apollo/client';
import { FileDragAndDropArea, Text, spacing } from '@components';
import React, { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useUserContext } from '@app/context/useUserContext';
import { clearSecretListCache } from '@app/ingestV2/secret/cacheUtils';
import {
    GcpKey,
    parseGcpKeyFile,
} from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/GcpKeyFileField/parseGcpKeyFile';
import { useSecrets } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/SecretField/useSecrets';
import { HelperText } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/shared/HelperText';
import { CommonFieldProps } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/types';
import { encodeSecret } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/utils';

import { useCreateSecretMutation } from '@graphql/ingestion.generated';

// Google's key files are about 2 KB.
const MAX_FILE_SIZE_BYTES = 100 * 1024;

const Container = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.xsm};
    width: 100%;
`;

type Status = { type: 'saving' } | { type: 'error'; message: string } | { type: 'success'; email: string };

/**
 * Fills the `credential.*` fields of a recipe form from a service account's JSON key file.
 * The private key is stored as a DataHub secret, and only a reference to it reaches the recipe.
 */
export function GcpKeyFileField({ field, updateFormValues }: CommonFieldProps) {
    const { t } = useTranslation('ingestion.sourceBuilder');
    const [status, setStatus] = useState<Status>();
    const apolloClient = useApolloClient();
    const { refetchSecrets } = useSecrets();
    const [createSecret] = useCreateSecretMutation();
    const canManageSecrets = !!useUserContext().platformPrivileges?.manageSecrets;
    // New secrets take a few seconds to show up in the secret list.
    const createdSecretsRef = useRef(new Set<string>());

    // Saving the secret takes a moment. Write through the latest callback, so that
    // edits made to the form meanwhile are not overwritten.
    const updateFormValuesRef = useRef(updateFormValues);
    useEffect(() => {
        updateFormValuesRef.current = updateFormValues;
    }, [updateFormValues]);

    const savePrivateKey = async (key: GcpKey) => {
        // Google key IDs are unique, so a secret with this name already holds this key.
        const name = `GCP_KEY_${key.privateKeyId}`;
        const { data } = await refetchSecrets();
        const exists =
            createdSecretsRef.current.has(name) || data?.listSecrets?.secrets?.some((secret) => secret.name === name);
        if (!exists) {
            await createSecret({
                variables: {
                    input: {
                        name,
                        // One line with escaped newlines, as in the file. Connectors unescape it.
                        value: key.privateKey.replace(/\n/g, '\\n'),
                        description: t('multiStep.gcpKeyFile.secretDescription', { email: key.clientEmail }),
                    },
                },
            });
            createdSecretsRef.current.add(name);
            setTimeout(() => clearSecretListCache(apolloClient), 3000);
        }
        return name;
    };

    const onFilesUpload = async (files: File[]) => {
        if (files.length === 0 || status?.type === 'saving') return;
        if (files.length > 1) {
            setStatus({ type: 'error', message: t('multiStep.gcpKeyFile.error.multipleFiles') });
            return;
        }
        if (files[0].size > MAX_FILE_SIZE_BYTES) {
            setStatus({ type: 'error', message: t('multiStep.gcpKeyFile.error.invalidFile') });
            return;
        }

        setStatus({ type: 'saving' });
        try {
            const result = parseGcpKeyFile(await files[0].text());
            if ('error' in result) {
                setStatus({ type: 'error', message: t(`multiStep.gcpKeyFile.error.${result.error}`) });
                return;
            }
            const { key } = result;
            const secretName = await savePrivateKey(key);
            updateFormValuesRef.current({
                'credential.client_email': key.clientEmail,
                'credential.private_key': encodeSecret(secretName),
                'credential.private_key_id': key.privateKeyId,
                'credential.client_id': key.clientId,
            });
            setStatus({ type: 'success', email: key.clientEmail });
        } catch (e) {
            setStatus({
                type: 'error',
                message: t('multiStep.secret.createError', { error: e instanceof Error ? e.message : '' }),
            });
        }
    };

    // The private key has to be saved as a secret, which the backend rejects without this privilege.
    if (!canManageSecrets) return null;

    return (
        <Container>
            <Text weight="bold">{field.label}</Text>
            <FileDragAndDropArea
                onFilesUpload={onFilesUpload}
                description={t('multiStep.gcpKeyFile.description')}
                fileInputTestId="gcp-key-file-input"
            />
            <div role="status">
                {!status && field.helper && <HelperText text={field.helper} />}
                {status?.type === 'saving' && <HelperText text={t('multiStep.gcpKeyFile.saving')} />}
                {status?.type === 'success' && (
                    <Text size="sm" color="textSuccess">
                        {t('multiStep.gcpKeyFile.success', { email: status.email })}
                    </Text>
                )}
                {status?.type === 'error' && (
                    <Text size="sm" color="textError">
                        {status.message}
                    </Text>
                )}
            </div>
        </Container>
    );
}
