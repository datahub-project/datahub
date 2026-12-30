import { ApolloClient, ApolloLink, ApolloProvider, InMemoryCache, Observable } from '@apollo/client';
import { act, fireEvent, render, screen } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

import { BrowseItemsButton } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/BrowseItemsButton';
import {
    ProbeContext,
    ProbeContextValue,
} from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/ProbeContext';
import themeV2 from '@conf/theme/themeV2';

const FOLDERS = 'https://drive.google.com/drive/folders/';
const browse = {
    command: 'browse_roots',
    buttonLabel: 'Browse folders',
    emptyMessage: 'Nothing is shared yet.',
    getValue: (id: string) => `${FOLDERS}${id}`,
    includesChildren: (values: any) => values.recursive !== false,
};
const ITEMS = [
    { id: 'aaa', name: 'Policies', type: 'my_drive_folder', configured: true },
    { id: 'bbb', name: 'Runbooks', type: 'shared_drive', configured: false },
];

let requests: any[];
let updateFormValues: ReturnType<typeof vi.fn>;

/** `result` is what the execution request holds each time it is polled. */
function renderButton(result: () => any, context: Partial<ProbeContextValue> = {}, formValues = {}) {
    const link = new ApolloLink((operation) => {
        requests.push(operation);
        const data =
            operation.operationName === 'createProbeSourceRequest'
                ? { createProbeSourceRequest: 'urn:li:dataHubExecutionRequest:1' }
                : {
                      executionRequest: {
                          urn: 'urn:li:dataHubExecutionRequest:1',
                          source: null,
                          input: null,
                          result: result(),
                      },
                  };
        return Observable.of({ data });
    });
    const client = new ApolloClient({ link, cache: new InMemoryCache({ addTypename: false }) });
    render(
        <ApolloProvider client={client}>
            <ThemeProvider theme={themeV2}>
                <ProbeContext.Provider value={{ recipe: 'source:\n    type: google-drive', ...context }}>
                    <BrowseItemsButton
                        fieldName="root_folder_ids"
                        browse={browse}
                        getFormValues={() => ({ root_folder_ids: [`${FOLDERS}aaa`], ...formValues })}
                        updateFormValues={updateFormValues}
                    />
                </ProbeContext.Provider>
            </ThemeProvider>
        </ApolloProvider>,
    );
    fireEvent.click(screen.getByTestId('browse-root_folder_ids'));
}

const finished = (report: any, status = 'SUCCESS') => ({
    status,
    structuredReport: { serializedValue: JSON.stringify(report) },
});
const advance = (ms: number) =>
    act(async () => {
        await vi.advanceTimersByTimeAsync(ms);
    });
const polls = () => requests.filter((request) => request.operationName !== 'createProbeSourceRequest').length;

describe('BrowseItemsButton', () => {
    beforeEach(() => {
        vi.useFakeTimers();
        requests = [];
        updateFormValues = vi.fn();
    });
    afterEach(() => {
        vi.useRealTimers();
    });

    it('starts from what the recipe has and fills the field with the picked items', async () => {
        renderButton(() => finished({ supported: true, result: ITEMS }));
        await advance(1500);

        expect(screen.getByTestId('browse-item-aaa')).toHaveAttribute('aria-checked', 'true');
        expect(screen.getByTestId('browse-item-bbb')).toHaveAttribute('aria-checked', 'false');

        fireEvent.click(screen.getByText('Runbooks'));
        fireEvent.click(screen.getByText('Use selected'));

        expect(updateFormValues).toHaveBeenCalledWith({ root_folder_ids: [`${FOLDERS}aaa`, `${FOLDERS}bbb`] });
        expect(screen.queryByTestId('browse-items-modal')).not.toBeInTheDocument();
    });

    const TREE = [
        { id: 'team', name: 'Team', type: 'shared_drive', configured: false },
        { id: 'other', name: 'Other', type: 'my_drive_folder', configured: false },
        { id: 'docs', name: 'Docs', type: 'shared_drive_folder', configured: false, parent_id: 'team' },
        { id: 'aaa', name: 'Policies', type: 'shared_drive_folder', configured: true, parent_id: 'docs' },
    ];
    const ticked = (id: string) => screen.getByTestId(`browse-item-${id}`).getAttribute('aria-checked');

    it('opens the way to what is already picked, and replaces it with a picked parent', async () => {
        renderButton(() => finished({ supported: true, result: TREE }));
        await advance(1500);
        expect([ticked('team'), ticked('docs'), ticked('aaa')]).toEqual(['mixed', 'mixed', 'true']);

        fireEvent.click(screen.getByText('Team'));
        expect([ticked('team'), ticked('docs'), ticked('aaa')]).toEqual(['true', 'true', 'true']);
        fireEvent.click(screen.getByText('Policies'));
        expect(ticked('aaa')).toBe('true');

        fireEvent.click(screen.getByText('Use selected'));
        expect(updateFormValues).toHaveBeenCalledWith({ root_folder_ids: [`${FOLDERS}team`] });
    });

    it('ticks each folder on its own when subfolders are not ingested', async () => {
        renderButton(() => finished({ supported: true, result: TREE }), {}, { recursive: false });
        await advance(1500);
        fireEvent.click(screen.getByText('Team'));
        expect([ticked('team'), ticked('docs'), ticked('aaa')]).toEqual(['true', 'mixed', 'true']);

        fireEvent.click(screen.getByText('Use selected'));
        expect(updateFormValues).toHaveBeenCalledWith({ root_folder_ids: [`${FOLDERS}aaa`, `${FOLDERS}team`] });
    });

    it('works from the keyboard', async () => {
        renderButton(() => finished({ supported: true, result: TREE }));
        await advance(1500);
        const tree = screen.getByRole('tree');
        const press = (...keys: string[]) => keys.forEach((key) => fireEvent.keyDown(tree, { key }));

        press('ArrowLeft');
        expect(screen.queryByText('Docs')).not.toBeInTheDocument();
        press('ArrowRight', 'ArrowRight', ' ');
        expect([ticked('team'), ticked('docs')]).toEqual(['mixed', 'true']);
        press('ArrowLeft', 'ArrowLeft', 'ArrowLeft', 'ArrowDown', 'Enter');
        expect(ticked('other')).toBe('true');
    });

    it('runs where and how the ingestion will run', async () => {
        renderButton(() => null, { executorId: 'remote', version: '1.9.0', ingestionSourceUrn: 'urn:li:source:1' });
        await advance(0);

        expect(requests[0].variables.input).toEqual({
            recipe: JSON.stringify({ source: { type: 'google-drive' } }),
            command: 'browse_roots',
            params: JSON.stringify({ limit: '1000' }),
            limit: 1000,
            version: '1.9.0',
            executorId: 'remote',
            ingestionSourceUrn: 'urn:li:source:1',
        });
        expect(screen.getByText('Running on executor "remote".')).toBeInTheDocument();
    });

    it('names the executor when it never answers, and stops asking', async () => {
        renderButton(() => null, { executorId: 'typo' });
        await advance(62_000);

        expect(screen.getByText(/No answer from executor "typo"/)).toBeInTheDocument();
        const before = polls();
        await advance(10_000);
        expect(polls()).toBe(before);
    });

    it('keeps waiting once an executor has picked the request up', async () => {
        let result: any = { status: 'RUNNING' };
        renderButton(() => result);
        await advance(120_000);
        expect(screen.getByRole('status')).toBeInTheDocument();

        result = finished({ supported: true, result: ITEMS });
        await advance(1500);
        expect(screen.getByText('Policies')).toBeInTheDocument();
    });

    it('stops asking when it is closed', async () => {
        renderButton(() => ({ status: 'RUNNING' }));
        await advance(2500);
        fireEvent.click(screen.getByText('Cancel'));
        const before = polls();
        await advance(10_000);

        expect(polls()).toBe(before);
        expect(updateFormValues).not.toHaveBeenCalled();
    });

    it.each([
        ['an old CLI', { supported: false, unsupported_reason: 'no probe' }, /can't list these items/],
        ['a failed probe', { supported: true, error: 'invalid_grant' }, /invalid_grant/],
        ['nothing to pick', { supported: true, result: [] }, /Nothing is shared yet/],
        [
            'a partial answer',
            { supported: true, result: ITEMS, failures: ['Shared drives: 403'] },
            /Shared drives: 403/,
        ],
        ['a cut-off list', { supported: true, result: ITEMS, truncated: true }, /Only the first 2 items/],
    ])('explains %s', async (_, report, message) => {
        renderButton(() => finished(report, 'FAILURE'));
        await advance(1500);

        expect(screen.getByText(message)).toBeInTheDocument();
    });
});
