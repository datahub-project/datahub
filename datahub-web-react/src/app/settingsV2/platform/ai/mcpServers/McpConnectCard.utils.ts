export enum McpClient {
    ClaudeCode = 'claude-code',
    ClaudeConnector = 'claude-connector',
    ChatGpt = 'chatgpt',
    Codex = 'codex',
    Cursor = 'cursor',
    VsCode = 'vscode',
    Other = 'other',
}

/** A client set up by pasting a config snippet or running a command. */
export type McpSnippetSetup = {
    kind: 'snippet';
    client: McpClient;
    /** Product name, shown as the tab label. */
    label: string;
    /** Config file the snippet goes in; undefined for a terminal command or plain settings. */
    configFile?: string;
    snippet: string;
    /** The environment variable the client reads the access token from, when it reads one. */
    tokenEnvVar?: string;
};

/**
 * A Claude custom connector, added by filling in a form in Claude. Claude calls the server from
 * Anthropic's cloud, so `url` must be reachable from the internet.
 */
export type McpConnectorSetup = {
    kind: 'connector';
    client: McpClient;
    label: string;
    name: string;
    url: string;
    /** The request header that carries the access token; undefined without token auth. */
    header?: { name: string; value: string };
};

/**
 * A custom MCP server added in the ChatGPT app (Settings > Plugins > Add > Add MCP server), over
 * Streamable HTTP, with the access token sent as a request header.
 */
export type McpChatGptSetup = {
    kind: 'chatgpt';
    client: McpClient;
    label: string;
    name: string;
    url: string;
    /** The request header that carries the access token; undefined without token auth. */
    header?: { name: string; value: string };
};

export type McpClientSetup = McpSnippetSetup | McpConnectorSetup | McpChatGptSetup;

// Shown in place of a real token, which the user creates on the Access Tokens page.
export const TOKEN_PLACEHOLDER = '<your-access-token>';

const SERVER_NAME = 'datahub';
const CONNECTOR_NAME = 'DataHub';
// Claude's Request headers list offers lowercase standard names; it sends the value as entered,
// so the value carries the Bearer scheme.
const CONNECTOR_AUTH_HEADER = 'authorization';
// Codex reads a streamable HTTP server's bearer token from an environment variable it names.
export const CODEX_TOKEN_ENV_VAR = 'DATAHUB_TOKEN';

function json(value: unknown): string {
    return JSON.stringify(value, null, 2);
}

const PRIVATE_HOST_SUFFIXES = ['.localhost', '.local', '.internal', '.lan', '.home.arpa'];

function isPrivateIpv4(host: string): boolean {
    const parts = host.split('.').map(Number);
    if (parts.length !== 4 || parts.some((part) => !Number.isInteger(part) || part < 0 || part > 255)) return false;
    const [a, b] = parts;
    return (
        a === 0 ||
        a === 10 ||
        a === 127 ||
        (a === 100 && b >= 64 && b <= 127) ||
        (a === 169 && b === 254) ||
        (a === 172 && b >= 16 && b <= 31) ||
        (a === 192 && b === 168)
    );
}

function isIpv4(host: string): boolean {
    return /^\d{1,3}(\.\d{1,3}){3}$/.test(host);
}

/**
 * Whether a URL looks reachable from the internet over HTTPS, as Claude custom connectors need. It can only rule out what the URL itself gives away (plain http, localhost, private
 * IP ranges, single-label and local-only host names); a public-looking name can still resolve
 * only inside a private network.
 */
export function isPublicHttpsUrl(url: string): boolean {
    let parsed: URL;
    try {
        parsed = new URL(url);
    } catch {
        return false;
    }
    if (parsed.protocol !== 'https:') return false;
    // A trailing dot makes a name absolute (`localhost.`) without changing what it resolves to.
    const host = parsed.hostname.toLowerCase().replace(/\.$/, '');
    // IPv6 literals come bracketed. Loopback, link-local and unique-local ranges are private, and
    // so is the IPv4-mapped range (`::ffff:10.0.0.1` parses as `::ffff:a00:1`), which is not
    // decoded here.
    if (host.startsWith('[')) {
        const v6 = host.slice(1, -1);
        return !(v6 === '::1' || v6 === '::' || /^f[cd]/.test(v6) || /^fe[89ab]/.test(v6) || v6.startsWith('::ffff:'));
    }
    if (isIpv4(host)) return !isPrivateIpv4(host);
    if (host === 'localhost' || !host.includes('.')) return false;
    return !PRIVATE_HOST_SUFFIXES.some((suffix) => host.endsWith(suffix));
}

/**
 * Copies `value` to the clipboard. False when the browser has no Clipboard API (outside a secure
 * context, such as DataHub served over plain HTTP) or refuses the write.
 */
export async function writeToClipboard(value: string): Promise<boolean> {
    if (!navigator.clipboard) return false;
    try {
        await navigator.clipboard.writeText(value);
        return true;
    } catch {
        return false;
    }
}

/**
 * The Claude option to recommend: the connector when Anthropic's cloud can reach `url`, else
 * Claude Code, which connects over HTTP from the user's machine.
 */
export function preferredClaudeClient(url: string): McpClient {
    return isPublicHttpsUrl(url) ? McpClient.ClaudeConnector : McpClient.ClaudeCode;
}

/**
 * Setup for each MCP client, pointing at `url`. With token auth, every request carries an
 * Authorization header with the user's access token; without it, none.
 */
export function buildMcpClientSetups(url: string, tokenAuth: boolean): McpClientSetup[] {
    const bearer = `Bearer ${TOKEN_PLACEHOLDER}`;
    const headers = tokenAuth ? { headers: { Authorization: bearer } } : {};
    return [
        {
            kind: 'snippet',
            client: McpClient.ClaudeCode,
            label: 'Claude Code',
            snippet: `claude mcp add --transport http ${SERVER_NAME} ${url}${
                tokenAuth ? ` \\\n  --header "Authorization: ${bearer}"` : ''
            }`,
        },
        {
            kind: 'connector',
            client: McpClient.ClaudeConnector,
            label: 'Claude (connector)',
            name: CONNECTOR_NAME,
            url,
            header: tokenAuth ? { name: CONNECTOR_AUTH_HEADER, value: bearer } : undefined,
        },
        {
            kind: 'chatgpt',
            client: McpClient.ChatGpt,
            label: 'ChatGPT',
            name: CONNECTOR_NAME,
            url,
            header: tokenAuth ? { name: 'Authorization', value: bearer } : undefined,
        },
        {
            kind: 'snippet',
            client: McpClient.Codex,
            label: 'Codex',
            configFile: '~/.codex/config.toml',
            snippet: [
                `[mcp_servers.${SERVER_NAME}]`,
                `url = "${url}"`,
                ...(tokenAuth ? [`bearer_token_env_var = "${CODEX_TOKEN_ENV_VAR}"`] : []),
            ].join('\n'),
            tokenEnvVar: tokenAuth ? CODEX_TOKEN_ENV_VAR : undefined,
        },
        {
            kind: 'snippet',
            client: McpClient.Cursor,
            label: 'Cursor',
            configFile: '~/.cursor/mcp.json',
            snippet: json({ mcpServers: { [SERVER_NAME]: { url, ...headers } } }),
        },
        {
            kind: 'snippet',
            client: McpClient.VsCode,
            label: 'VS Code',
            configFile: '.vscode/mcp.json',
            snippet: json({ servers: { [SERVER_NAME]: { type: 'http', url, ...headers } } }),
        },
        {
            kind: 'snippet',
            client: McpClient.Other,
            label: 'Other',
            snippet: [
                `URL: ${url}`,
                'Transport: Streamable HTTP',
                ...(tokenAuth ? [`Header: Authorization: ${bearer}`] : []),
            ].join('\n'),
        },
    ];
}
