import { useApolloClient } from '@apollo/client';
import { useCallback, useEffect, useRef, useState } from 'react';

import { EXECUTION_REQUEST_STATUS_PENDING, EXECUTION_REQUEST_STATUS_RUNNING } from '@app/ingestV2/executions/constants';
import { getRecipeJson } from '@app/ingestV2/source/builder/RecipeForm/TestConnection/TestConnectionButton';
import { ProbeContextValue } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/ProbeContext';
import { ProbeReport } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/utils';
import { pollingContext } from '@src/apolloPolling';

import {
    CreateProbeSourceRequestDocument,
    CreateProbeSourceRequestMutation,
    GetIngestionExecutionRequestDocument,
    GetIngestionExecutionRequestQuery,
} from '@graphql/ingestion.generated';

const POLL_INTERVAL_MS = 1000;
// An executor picks a request up within seconds. One that doesn't exist never does.
const PICKUP_TIMEOUT_MS = 60 * 1000;
// Covers installing the connector, which happens before the probe starts.
const TOTAL_TIMEOUT_MS = 10 * 60 * 1000;

export type ProbeErrorCode = 'noAnswer' | 'tooSlow' | 'unexpected' | 'unsupported';

export type ProbeState =
    | { status: 'idle' }
    | { status: 'loading' }
    | { status: 'error'; code: ProbeErrorCode; detail?: string }
    | { status: 'done'; report: ProbeReport };

const sleep = (ms: number) =>
    new Promise((resolve) => {
        setTimeout(resolve, ms);
    });

function toState(serializedReport?: string | null): ProbeState {
    let report: ProbeReport;
    try {
        report = JSON.parse(serializedReport || '');
    } catch {
        return { status: 'error', code: 'unexpected' };
    }
    // A connector older than the command does not know its name.
    if (report.supported === false || report.error?.startsWith('unknown probe method')) {
        return { status: 'error', code: 'unsupported' };
    }
    if (report.error || !Array.isArray(report.result)) {
        return { status: 'error', code: 'unexpected', detail: report.error };
    }
    return { status: 'done', report };
}

/** Runs a probe command against the source of the recipe being edited, and waits for its answer. */
export function useProbe() {
    const client = useApolloClient();
    const [state, setState] = useState<ProbeState>({ status: 'idle' });
    // Identifies the latest run, so that one that was closed or restarted stops polling.
    const runRef = useRef(0);

    const reset = useCallback(() => {
        runRef.current += 1;
        setState({ status: 'idle' });
    }, []);

    useEffect(
        () => () => {
            runRef.current += 1;
        },
        [],
    );

    const run = useCallback(
        async (context: ProbeContextValue, command: string, limit: number) => {
            const recipe = getRecipeJson(context.recipe);
            if (!recipe) return;

            runRef.current += 1;
            const thisRun = runRef.current;
            const isCurrent = () => runRef.current === thisRun;
            const finish = (newState: ProbeState) => {
                if (isCurrent()) setState(newState);
            };

            setState({ status: 'loading' });
            let urn: string | null | undefined;
            try {
                const { data } = await client.mutate<CreateProbeSourceRequestMutation>({
                    mutation: CreateProbeSourceRequestDocument,
                    variables: {
                        input: {
                            recipe,
                            command,
                            params: JSON.stringify({ limit: String(limit) }),
                            limit,
                            version: context.version || undefined,
                            executorId: context.executorId || undefined,
                            ingestionSourceUrn: context.ingestionSourceUrn,
                        },
                    },
                });
                urn = data?.createProbeSourceRequest;
            } catch (e) {
                finish({ status: 'error', code: 'unexpected', detail: e instanceof Error ? e.message : undefined });
                return;
            }

            const startedAt = Date.now();
            let isPickedUp = false;
            /* eslint-disable no-await-in-loop */
            while (isCurrent()) {
                await sleep(POLL_INTERVAL_MS);
                if (!isCurrent()) return;
                try {
                    const { data } = await client.query<GetIngestionExecutionRequestQuery>(
                        pollingContext({
                            query: GetIngestionExecutionRequestDocument,
                            variables: { urn },
                            fetchPolicy: 'no-cache' as const,
                        }),
                    );
                    const result = data?.executionRequest?.result;
                    if (result?.status && result.status !== EXECUTION_REQUEST_STATUS_PENDING) {
                        isPickedUp = true;
                        if (result.status !== EXECUTION_REQUEST_STATUS_RUNNING) {
                            finish(toState(result.structuredReport?.serializedValue));
                            return;
                        }
                    }
                } catch {
                    // One failed poll is no answer either way. The timeouts below end the wait.
                }
                const elapsed = Date.now() - startedAt;
                if (!isPickedUp && elapsed > PICKUP_TIMEOUT_MS) {
                    finish({ status: 'error', code: 'noAnswer' });
                    return;
                }
                if (elapsed > TOTAL_TIMEOUT_MS) {
                    finish({ status: 'error', code: 'tooSlow' });
                    return;
                }
            }
            /* eslint-enable no-await-in-loop */
        },
        [client],
    );

    return { state, run, reset };
}
