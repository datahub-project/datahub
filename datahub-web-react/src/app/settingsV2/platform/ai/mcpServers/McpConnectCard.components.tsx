import { Copy } from '@phosphor-icons/react/dist/csr/Copy';
import React from 'react';
import { Trans, useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import {
    type McpChatGptSetup,
    McpClient,
    type McpConnectorSetup,
    type McpSnippetSetup,
    isPublicHttpsUrl,
    writeToClipboard,
} from '@app/settingsV2/platform/ai/mcpServers/McpConnectCard.utils';
import { Alert, Button, Text, toast } from '@src/alchemy-components';

const ACCESS_TOKENS_PATH = '/settings/tokens';
// Test id prefixes of the form-based setups' fields (-name, -url, -header).
const CONNECTOR_TEST_ID = 'mcp-connect-connector';
const CHATGPT_TEST_ID = 'mcp-connect-chatgpt';

const AuthRow = styled.div`
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 12px;
`;

const AuthText = styled.div`
    display: flex;
    flex-direction: column;
    gap: 2px;
    flex: 1;
    min-width: 240px;
`;

const TokenLink = styled(Link)`
    font-size: 14px;
    font-weight: 600;
    color: ${(props) => props.theme.colors.hyperlinks};
`;

const SnippetHeader = styled.div`
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
`;

const Snippet = styled.pre`
    margin: 0;
    padding: 12px;
    border: 1px solid ${(props) => props.theme.colors.border};
    border-radius: 8px;
    background: ${(props) => props.theme.colors.bgSurface};
    color: ${(props) => props.theme.colors.text};
    font-family: monospace;
    font-size: 12px;
    white-space: pre-wrap;
    word-break: break-all;
`;

const SetupColumn = styled.div`
    display: flex;
    flex-direction: column;
    gap: 12px;
`;

const Steps = styled.ol`
    margin: 0;
    padding-left: 20px;
    display: flex;
    flex-direction: column;
    gap: 8px;
    color: ${(props) => props.theme.colors.text};
`;

const Fields = styled.div`
    display: flex;
    flex-direction: column;
    gap: 4px;
    margin-top: 6px;
`;

const FieldRow = styled.div`
    display: grid;
    grid-template-columns: minmax(80px, max-content) minmax(0, 1fr) auto;
    align-items: center;
    gap: 8px;
`;

const FieldValue = styled.code`
    min-width: 0;
    padding: 4px 8px;
    border: 1px solid ${(props) => props.theme.colors.border};
    border-radius: 6px;
    background: ${(props) => props.theme.colors.bgSurface};
    color: ${(props) => props.theme.colors.text};
    font-family: monospace;
    font-size: 12px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
`;

// Inline text button that switches the setup to another client.
const SwitchClientButton = styled.button`
    padding: 0;
    border: none;
    background: none;
    cursor: pointer;
    font: inherit;
    font-weight: 600;
    color: ${(props) => props.theme.colors.hyperlinks};
    &:hover {
        text-decoration: underline;
    }
`;

function useCopy() {
    const { t } = useTranslation('settings.ai');
    return (value: string) =>
        writeToClipboard(value).then((copied) =>
            copied
                ? toast.success(t('platform.ai.mcpConnect.copied'))
                : toast.error(t('platform.ai.mcpConnect.copyFailed')),
        );
}

/** How requests to DataHub's MCP server authenticate, following DataHub's token auth setting. */
export function McpAuthNotice({ tokenAuth }: { tokenAuth: boolean }) {
    const { t } = useTranslation('settings.ai');
    if (!tokenAuth) {
        return (
            <Alert
                variant="warning"
                title={t('platform.ai.mcpConnect.noAuthTitle')}
                description={t('platform.ai.mcpConnect.noAuthBody')}
                data-testid="mcp-connect-no-auth"
            />
        );
    }
    return (
        <AuthRow data-testid="mcp-connect-token-auth">
            <AuthText>
                <Text weight="bold">{t('platform.ai.mcpConnect.tokenAuthTitle')}</Text>
                <Text color="gray">{t('platform.ai.mcpConnect.tokenAuthBody')}</Text>
            </AuthText>
            {/* The app router's basename adds the base path DataHub is served under. */}
            <TokenLink to={ACCESS_TOKENS_PATH} data-testid="mcp-connect-token-link">
                {t('platform.ai.mcpConnect.createToken')}
            </TokenLink>
        </AuthRow>
    );
}

/** A config snippet or command to paste, with a copy button. */
export function McpSnippetSetupView({ setup }: { setup: McpSnippetSetup }) {
    const { t } = useTranslation('settings.ai');
    const copy = useCopy();
    let hint = t('platform.ai.mcpConnect.otherHint');
    if (setup.configFile) hint = t('platform.ai.mcpConnect.addToFile', { file: setup.configFile });
    else if (setup.client === McpClient.ClaudeCode) hint = t('platform.ai.mcpConnect.runInTerminal');

    return (
        <SetupColumn>
            <div>
                <SnippetHeader>
                    <Text color="gray" size="sm">
                        {hint}
                    </Text>
                    <Button variant="text" size="sm" icon={{ icon: Copy }} onClick={() => copy(setup.snippet)}>
                        {t('platform.ai.mcpConnect.copy')}
                    </Button>
                </SnippetHeader>
                <Snippet data-testid="mcp-connect-snippet">{setup.snippet}</Snippet>
            </div>
            {setup.tokenEnvVar && (
                <Text color="gray" size="sm" data-testid="mcp-connect-token-env-var">
                    <Trans
                        t={t}
                        i18nKey="platform.ai.mcpConnect.tokenEnvVarNote"
                        values={{ envVar: setup.tokenEnvVar }}
                        components={{ code: <code /> }}
                    />
                </Text>
            )}
            {setup.client === McpClient.Codex && (
                <Text color="gray" size="sm" data-testid="mcp-connect-codex-app">
                    <Trans
                        t={t}
                        i18nKey={
                            setup.tokenEnvVar
                                ? 'platform.ai.mcpConnect.codexAppNoteToken'
                                : 'platform.ai.mcpConnect.codexAppNote'
                        }
                        values={{ envVar: setup.tokenEnvVar }}
                        components={{ strong: <strong /> }}
                    />
                </Text>
            )}
        </SetupColumn>
    );
}

function CopyField({ label, value, testId }: { label: string; value: string; testId: string }) {
    const { t } = useTranslation('settings.ai');
    const copy = useCopy();
    return (
        <FieldRow>
            <Text color="gray" size="sm">
                {label}
            </Text>
            <FieldValue title={value} data-testid={testId}>
                {value}
            </FieldValue>
            <Button
                variant="text"
                size="sm"
                icon={{ icon: Copy }}
                onClick={() => copy(value)}
                aria-label={t('platform.ai.mcpConnect.copyField', { field: label })}
            />
        </FieldRow>
    );
}

type FormHeader = { name: string; value: string };

/** The name and URL fields of a client's "add MCP server" form, each with a copy button. */
function NameAndUrlFields({
    name,
    url,
    urlLabel,
    testIdPrefix,
}: {
    name: string;
    url: string;
    urlLabel: string;
    testIdPrefix: string;
}) {
    const { t } = useTranslation('settings.ai');
    return (
        <Fields>
            <CopyField
                label={t('platform.ai.mcpConnect.connectorNameField')}
                value={name}
                testId={`${testIdPrefix}-name`}
            />
            <CopyField label={urlLabel} value={url} testId={`${testIdPrefix}-url`} />
        </Fields>
    );
}

/** The form step that adds the access token as a request header, or says to leave auth empty. */
function AuthHeaderStep({
    header,
    headerKey,
    noAuthKey,
    testIdPrefix,
}: {
    header?: FormHeader;
    headerKey: string;
    noAuthKey: string;
    testIdPrefix: string;
}) {
    const { t } = useTranslation('settings.ai');
    const strong = <strong />;
    if (!header) {
        return (
            <li>
                <Text>
                    <Trans t={t} i18nKey={noAuthKey} components={{ strong }} />
                </Text>
            </li>
        );
    }
    return (
        <li>
            <Text>
                <Trans t={t} i18nKey={headerKey} values={{ header: header.name }} components={{ strong }} />
            </Text>
            <Fields>
                <CopyField label={header.name} value={header.value} testId={`${testIdPrefix}-header`} />
            </Fields>
        </li>
    );
}

type ConnectorSetupProps = {
    setup: McpConnectorSetup;
    /** Switches the setup to another client, for the "use Claude Code instead" links. */
    onSelectClient: (client: McpClient) => void;
};

/**
 * Steps for adding DataHub as a Claude custom connector (claude.ai and Claude Desktop), which
 * Claude calls from Anthropic's cloud. Field names follow Anthropic's "Add custom connector"
 * dialog: https://claude.com/docs/connectors/custom/add-unlisted
 */
export function McpConnectorSetupView({ setup, onSelectClient }: ConnectorSetupProps) {
    const { t } = useTranslation('settings.ai');
    const isPublic = isPublicHttpsUrl(setup.url);
    const strong = <strong />;
    const switchToClaudeCode = (
        <SwitchClientButton
            type="button"
            onClick={() => onSelectClient(McpClient.ClaudeCode)}
            data-testid="mcp-connect-use-claude-code"
        />
    );

    return (
        <SetupColumn data-testid="mcp-connect-connector">
            {isPublic ? (
                <Text color="gray" size="sm" data-testid="mcp-connect-connector-recommended">
                    {t('platform.ai.mcpConnect.connectorRecommended')}
                </Text>
            ) : (
                <Alert
                    variant="warning"
                    title={t('platform.ai.mcpConnect.connectorPrivateTitle')}
                    description={
                        <Trans
                            t={t}
                            i18nKey="platform.ai.mcpConnect.connectorPrivateBody"
                            components={{ claudeCode: switchToClaudeCode }}
                        />
                    }
                    data-testid="mcp-connect-connector-private"
                />
            )}
            <Steps>
                <li>
                    <Text>
                        <Trans t={t} i18nKey="platform.ai.mcpConnect.connectorStepOpen" components={{ strong }} />
                    </Text>
                </li>
                <li>
                    <Text>{t('platform.ai.mcpConnect.connectorStepFields')}</Text>
                    <NameAndUrlFields
                        name={setup.name}
                        url={setup.url}
                        urlLabel={t('platform.ai.mcpConnect.connectorUrlField')}
                        testIdPrefix={CONNECTOR_TEST_ID}
                    />
                </li>
                <AuthHeaderStep
                    header={setup.header}
                    headerKey="platform.ai.mcpConnect.connectorStepHeader"
                    noAuthKey="platform.ai.mcpConnect.connectorStepNoAuth"
                    testIdPrefix={CONNECTOR_TEST_ID}
                />
                <li>
                    <Text>
                        <Trans t={t} i18nKey="platform.ai.mcpConnect.connectorStepAdd" components={{ strong }} />
                    </Text>
                </li>
            </Steps>
            <Text color="gray" size="sm">
                <Trans
                    t={t}
                    i18nKey={
                        setup.header
                            ? 'platform.ai.mcpConnect.connectorTeamNoteToken'
                            : 'platform.ai.mcpConnect.connectorTeamNote'
                    }
                    components={{ strong }}
                />
            </Text>
            {setup.header && (
                <Text color="gray" size="sm" data-testid="mcp-connect-connector-headers-beta">
                    <Trans
                        t={t}
                        i18nKey="platform.ai.mcpConnect.connectorHeadersBeta"
                        components={{ strong, claudeCode: switchToClaudeCode }}
                    />
                </Text>
            )}
        </SetupColumn>
    );
}

/**
 * Steps for adding DataHub to the ChatGPT desktop app as a custom MCP server, under Settings >
 * Plugins > Add > Add MCP server, over Streamable HTTP. The desktop app connects from the user's
 * machine and shares Codex's MCP configuration, so a private URL and a request header both work:
 * https://learn.chatgpt.com/docs/extend/mcp.md. ChatGPT on the web connects from OpenAI's
 * servers instead, which the note below says.
 */
export function McpChatGptSetupView({
    setup,
    onSelectClient,
}: {
    setup: McpChatGptSetup;
    /** Switches the setup to another client, for the "use Codex instead" link. */
    onSelectClient: (client: McpClient) => void;
}) {
    const { t } = useTranslation('settings.ai');
    const strong = <strong />;
    const isPublic = isPublicHttpsUrl(setup.url);
    const switchToCodex = (
        <SwitchClientButton
            type="button"
            onClick={() => onSelectClient(McpClient.Codex)}
            data-testid="mcp-connect-use-codex"
        />
    );

    return (
        <SetupColumn data-testid="mcp-connect-chatgpt">
            {!isPublic && (
                <Alert
                    variant="warning"
                    title={t('platform.ai.mcpConnect.chatGptPrivateTitle')}
                    description={
                        <Trans
                            t={t}
                            i18nKey="platform.ai.mcpConnect.chatGptPrivateBody"
                            components={{ codex: switchToCodex }}
                        />
                    }
                    data-testid="mcp-connect-chatgpt-private"
                />
            )}
            <Steps>
                <li>
                    <Text>
                        <Trans t={t} i18nKey="platform.ai.mcpConnect.chatGptStepOpen" components={{ strong }} />
                    </Text>
                </li>
                <li>
                    <Text>
                        <Trans t={t} i18nKey="platform.ai.mcpConnect.chatGptStepFields" components={{ strong }} />
                    </Text>
                    <NameAndUrlFields
                        name={setup.name}
                        url={setup.url}
                        urlLabel={t('platform.ai.mcpConnect.chatGptUrlField')}
                        testIdPrefix={CHATGPT_TEST_ID}
                    />
                </li>
                <AuthHeaderStep
                    header={setup.header}
                    headerKey="platform.ai.mcpConnect.chatGptStepHeader"
                    noAuthKey="platform.ai.mcpConnect.chatGptStepNoAuth"
                    testIdPrefix={CHATGPT_TEST_ID}
                />
                <li>
                    <Text>{t('platform.ai.mcpConnect.chatGptStepSave')}</Text>
                </li>
            </Steps>
            {isPublic && (
                <Text color="gray" size="sm" data-testid="mcp-connect-chatgpt-desktop">
                    {t('platform.ai.mcpConnect.chatGptDesktopNote')}
                </Text>
            )}
        </SetupColumn>
    );
}
