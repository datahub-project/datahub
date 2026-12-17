import { fireEvent, render, screen, waitFor } from '@testing-library/react';
import React from 'react';
import { BrowserRouter, MemoryRouter } from 'react-router-dom';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { McpConnectCard } from '@app/settingsV2/platform/ai/mcpServers/McpConnectCard';
import { isPublicHttpsUrl, writeToClipboard } from '@app/settingsV2/platform/ai/mcpServers/McpConnectCard.utils';
import CustomThemeProvider from '@src/CustomThemeProvider';
import { toast } from '@src/alchemy-components';
import { resetCachedBasePath } from '@utils/runtimeBasePath';

const mockAuthConfig = { tokenAuthEnabled: true };
vi.mock('@app/useAppConfig', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useAppConfig: () => ({ config: { authConfig: mockAuthConfig } }),
}));

function renderCard(router: 'memory' | 'browser' = 'memory') {
    const card = (
        <CustomThemeProvider>
            <McpConnectCard />
        </CustomThemeProvider>
    );
    // The app's router takes the base path as its basename.
    return render(
        router === 'browser' ? (
            <BrowserRouter basename="/datahub">{card}</BrowserRouter>
        ) : (
            <MemoryRouter>{card}</MemoryRouter>
        ),
    );
}

const ORIGIN = window.location.origin;

const snippet = () => screen.getByTestId('mcp-connect-snippet').textContent ?? '';

describe('McpConnectCard', () => {
    afterEach(() => {
        mockAuthConfig.tokenAuthEnabled = true;
        document.querySelector('base')?.remove();
        resetCachedBasePath();
        window.location.pathname = '/';
        (window.location as { origin: string }).origin = ORIGIN;
    });

    it('sets clients up with an access token when token auth is on', () => {
        renderCard();
        const url = `${window.location.origin}/mcp`;

        expect(screen.getByTestId('mcp-connect-token-link')).toHaveAttribute('href', '/settings/tokens');
        expect(screen.queryByTestId('mcp-connect-no-auth')).not.toBeInTheDocument();
        expect(snippet()).toContain(`claude mcp add --transport http datahub ${url}`);
        expect(snippet()).toContain('--header "Authorization: Bearer <your-access-token>"');

        fireEvent.click(screen.getByTestId('mcp-connect-client-cursor'));
        expect(JSON.parse(snippet())).toEqual({
            mcpServers: { datahub: { url, headers: { Authorization: 'Bearer <your-access-token>' } } },
        });

        fireEvent.click(screen.getByTestId('mcp-connect-client-codex'));
        expect(snippet()).toBe(
            ['[mcp_servers.datahub]', `url = "${url}"`, 'bearer_token_env_var = "DATAHUB_TOKEN"'].join('\n'),
        );
        expect(screen.getByTestId('mcp-connect-token-env-var')).toHaveTextContent('DATAHUB_TOKEN');
        expect(screen.getByTestId('mcp-connect-codex-app')).toHaveTextContent('Bearer token env var');
    });

    it('walks through adding DataHub in the ChatGPT app with the token as a request header', () => {
        (window.location as { origin: string }).origin = 'https://datahub.example.com';
        renderCard();
        fireEvent.click(screen.getByTestId('mcp-connect-client-chatgpt'));

        expect(screen.getByText('Add MCP server')).toBeInTheDocument();
        expect(screen.getByText('Streamable HTTP')).toBeInTheDocument();
        expect(screen.getByTestId('mcp-connect-chatgpt-url')).toHaveTextContent(`${window.location.origin}/mcp`);
        const header = screen.getByTestId('mcp-connect-chatgpt-header');
        expect(header).toHaveTextContent('Bearer <your-access-token>');
        // The value goes under the Authorization header, not any other name.
        expect(header.previousElementSibling).toHaveTextContent(/^Authorization$/);
        expect(screen.getByTestId('mcp-connect-chatgpt-desktop')).toHaveTextContent('desktop app');
        expect(screen.queryByTestId('mcp-connect-chatgpt-private')).not.toBeInTheDocument();
    });

    it('warns that ChatGPT on the web cannot reach a private URL and points to Codex', () => {
        (window.location as { origin: string }).origin = 'http://localhost:9002';
        renderCard();
        fireEvent.click(screen.getByTestId('mcp-connect-client-chatgpt'));

        expect(screen.getByTestId('mcp-connect-chatgpt-private')).toHaveTextContent('desktop app');
        expect(screen.getByTestId('mcp-connect-chatgpt-url')).toHaveTextContent('http://localhost:9002/mcp');
        fireEvent.click(screen.getByTestId('mcp-connect-use-codex'));
        expect(snippet()).toContain('url = "http://localhost:9002/mcp"');
    });

    it('adds DataHub in the ChatGPT app without a header when token auth is off', () => {
        mockAuthConfig.tokenAuthEnabled = false;
        renderCard();
        fireEvent.click(screen.getByTestId('mcp-connect-client-chatgpt'));

        expect(screen.queryByTestId('mcp-connect-chatgpt-header')).not.toBeInTheDocument();
        expect(screen.getByText('Headers')).toBeInTheDocument();
    });

    it('never suggests a local npx bridge', () => {
        renderCard();

        const tabs = screen.getAllByTestId(/^mcp-connect-client-/).map((tab) => tab.getAttribute('data-testid'));
        expect(tabs).not.toContain('mcp-connect-client-claude-desktop');
        tabs.forEach((tab) => {
            fireEvent.click(screen.getByTestId(tab as string));
            expect(document.body.textContent).not.toMatch(/npx|mcp-remote/);
        });
    });

    it('sets clients up without a token, and warns that calls run as the system user, when token auth is off', () => {
        mockAuthConfig.tokenAuthEnabled = false;
        renderCard();

        expect(screen.getByTestId('mcp-connect-no-auth')).toHaveTextContent("run as DataHub's system user");
        expect(screen.queryByTestId('mcp-connect-token-link')).not.toBeInTheDocument();
        expect(snippet()).toBe(`claude mcp add --transport http datahub ${window.location.origin}/mcp`);

        fireEvent.click(screen.getByTestId('mcp-connect-client-vscode'));
        expect(JSON.parse(snippet())).toEqual({
            servers: { datahub: { type: 'http', url: `${window.location.origin}/mcp` } },
        });

        fireEvent.click(screen.getByTestId('mcp-connect-client-codex'));
        expect(snippet()).toBe(`[mcp_servers.datahub]\nurl = "${window.location.origin}/mcp"`);
        expect(screen.queryByTestId('mcp-connect-token-env-var')).not.toBeInTheDocument();
    });

    it('keeps the base path DataHub is served under in the URL and the token link', () => {
        // setupTests swaps window.location for a plain object, so set the path directly.
        window.location.pathname = '/datahub/settings/ai/mcp-servers';
        const base = document.createElement('base');
        base.setAttribute('href', '/datahub/');
        document.head.appendChild(base);
        resetCachedBasePath();
        renderCard('browser');

        expect(snippet()).toContain(`${window.location.origin}/datahub/mcp`);
        expect(screen.getByTestId('mcp-connect-token-link')).toHaveAttribute('href', '/datahub/settings/tokens');
    });

    it('walks through adding a Claude connector with the token as a request header on a public HTTPS URL', () => {
        (window.location as { origin: string }).origin = 'https://datahub.example.com';
        renderCard();
        fireEvent.click(screen.getByTestId('mcp-connect-client-claude-connector'));

        expect(screen.getByTestId('mcp-connect-connector-recommended')).toBeInTheDocument();
        expect(screen.queryByTestId('mcp-connect-connector-private')).not.toBeInTheDocument();
        expect(screen.getByTestId('mcp-connect-connector-url')).toHaveTextContent('https://datahub.example.com/mcp');
        expect(screen.getByTestId('mcp-connect-connector-header')).toHaveTextContent('Bearer <your-access-token>');
        expect(screen.getAllByText('authorization').length).toBeGreaterThan(0);
        expect(screen.getByTestId('mcp-connect-connector-headers-beta')).toBeInTheDocument();
    });

    it('adds the connector without a header when token auth is off', () => {
        (window.location as { origin: string }).origin = 'https://datahub.example.com';
        mockAuthConfig.tokenAuthEnabled = false;
        renderCard();
        fireEvent.click(screen.getByTestId('mcp-connect-client-claude-connector'));

        expect(screen.queryByTestId('mcp-connect-connector-header')).not.toBeInTheDocument();
        expect(screen.getByText('No sign-in')).toBeInTheDocument();
    });

    it('points to Claude Code when Anthropic cannot reach the URL', () => {
        (window.location as { origin: string }).origin = 'http://localhost:9002';
        renderCard();
        fireEvent.click(screen.getByTestId('mcp-connect-client-claude-connector'));

        expect(screen.getByTestId('mcp-connect-connector-private')).toBeInTheDocument();
        fireEvent.click(screen.getAllByTestId('mcp-connect-use-claude-code')[0]);
        expect(snippet()).toContain('claude mcp add --transport http datahub http://localhost:9002/mcp');
    });
});

describe('isPublicHttpsUrl', () => {
    it('accepts HTTPS URLs on public host names and addresses', () => {
        expect(isPublicHttpsUrl('https://datahub.example.com/mcp')).toBe(true);
        expect(isPublicHttpsUrl('https://8.8.8.8/mcp')).toBe(true);
    });

    it('rejects plain HTTP, localhost, private addresses and local-only names', () => {
        expect(isPublicHttpsUrl('http://datahub.example.com/mcp')).toBe(false);
        expect(isPublicHttpsUrl('https://localhost:9002/mcp')).toBe(false);
        expect(isPublicHttpsUrl('https://10.0.0.5/mcp')).toBe(false);
        expect(isPublicHttpsUrl('https://192.168.1.20/mcp')).toBe(false);
        expect(isPublicHttpsUrl('https://172.20.0.1/mcp')).toBe(false);
        expect(isPublicHttpsUrl('https://[::1]/mcp')).toBe(false);
        expect(isPublicHttpsUrl('https://datahub.local/mcp')).toBe(false);
        expect(isPublicHttpsUrl('https://datahub/mcp')).toBe(false);
    });

    it('rejects absolute local names and IPv4-mapped IPv6 addresses', () => {
        expect(isPublicHttpsUrl('https://localhost./mcp')).toBe(false);
        expect(isPublicHttpsUrl('https://datahub.local./mcp')).toBe(false);
        expect(isPublicHttpsUrl('https://[::ffff:10.0.0.1]/mcp')).toBe(false);
    });
});

describe('copying', () => {
    const setClipboard = (clipboard: Partial<Clipboard> | undefined) =>
        Object.defineProperty(navigator, 'clipboard', { value: clipboard, configurable: true });

    afterEach(() => {
        setClipboard(undefined);
    });

    it('reports whether the browser copied the value', async () => {
        setClipboard({ writeText: vi.fn().mockResolvedValue(undefined) });
        expect(await writeToClipboard('x')).toBe(true);

        setClipboard({ writeText: vi.fn().mockRejectedValue(new Error('denied')) });
        expect(await writeToClipboard('x')).toBe(false);

        // Outside a secure context (DataHub over plain HTTP) there is no Clipboard API, so the
        // copy falls back to execCommand.
        setClipboard(undefined);
        const execCommand = vi.fn().mockReturnValue(true);
        Object.defineProperty(document, 'execCommand', { value: execCommand, configurable: true });
        expect(await writeToClipboard('x')).toBe(true);
        execCommand.mockReturnValue(false);
        expect(await writeToClipboard('x')).toBe(false);
    });

    it('confirms a copied setup and says when the copy failed', async () => {
        const success = vi.spyOn(toast, 'success');
        const error = vi.spyOn(toast, 'error');
        const writeText = vi.fn().mockResolvedValueOnce(undefined).mockRejectedValueOnce(new Error('denied'));
        setClipboard({ writeText });
        renderCard();
        const copyButton = screen.getByRole('button', { name: 'Copy' });

        fireEvent.click(copyButton);
        await waitFor(() => expect(success).toHaveBeenCalledWith('Setup copied.'));
        expect(writeText).toHaveBeenCalledWith(snippet());

        fireEvent.click(copyButton);
        await waitFor(() => expect(error).toHaveBeenCalledWith("Couldn't copy the setup."));
        success.mockRestore();
        error.mockRestore();
    });
});
