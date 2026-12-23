import { Button, Text, Tooltip } from '@components';
import { Checkbox, Collapse, Form, Input, Typography } from 'antd';
import React, { useState } from 'react';
import styled from 'styled-components';

import OwnersSection from '@app/domainV2/OwnersSection';
import { SourceBuilderState, StepProps, StringMapEntryInput } from '@app/ingest/source/builder/types';
import { useBundledVenvToggle } from '@app/ingest/source/builder/useBundledVenvToggle';
import { RequiredFieldForm } from '@app/sharedV2/form/RequiredFieldForm';
import { useAppConfig } from '@app/useAppConfig';
import { ModalButtonContainer } from '@src/app/sharedV2/button/styledComponents';

const ControlsContainer = styled.div`
    display: flex;
    justify-content: space-between;
    margin-top: 8px;
`;

const ExtraEnvKey = 'extra_env_vars';
const ExtraReqKey = 'extra_pip_requirements';
const ExtraPluginKey = 'extra_pip_plugins';

export const NameSourceStep = ({ state, updateState, prev, submit, selectedSource }: StepProps) => {
    const { config } = useAppConfig();
    // The server can take every CLI version from its version matrix, in which case a version set
    // here would be ignored. Only `bundled` is still honored, so it gets a checkbox instead.
    const isCliVersionEditable = config.managedIngestionConfig.sourceCliVersionEnabled !== false;
    const existingOwnerUrns = (selectedSource?.ownership?.owners || []).map((o) => o.owner.urn);
    const [selectedOwnerUrns, setSelectedOwnerUrns] = useState<string[]>(existingOwnerUrns);

    const setName = (stagedName: string) => {
        const newState: SourceBuilderState = {
            ...state,
            name: stagedName,
        };
        updateState(newState);
    };

    const handleOwnerUrnsChange = (urns: string[]) => {
        setSelectedOwnerUrns(urns);
        const newUrns = urns.filter((urn) => !existingOwnerUrns.includes(urn));
        const newState: SourceBuilderState = {
            ...state,
            owners: newUrns,
        };
        updateState(newState);
    };

    const setExecutorId = (execId: string) => {
        const newState: SourceBuilderState = {
            ...state,
            config: {
                ...state.config,
                executorId: execId,
            },
        };
        updateState(newState);
    };

    const setVersion = (version: string) => {
        const newState: SourceBuilderState = {
            ...state,
            config: {
                ...state.config,
                version,
            },
        };
        updateState(newState);
    };

    const { isBundled, setBundled } = useBundledVenvToggle(state.config?.version, setVersion);

    const setDebugMode = (debugMode: boolean) => {
        const newState: SourceBuilderState = {
            ...state,
            config: {
                ...state.config,
                debugMode,
            },
        };
        updateState(newState);
    };

    const retrieveExtraEnvs = () => {
        const extraArgs: StringMapEntryInput[] = state.config?.extraArgs ? [...state.config?.extraArgs] : [];
        const index: number = extraArgs.findIndex((entry) => entry.key === ExtraEnvKey) as number;
        if (index > -1) {
            return extraArgs[index].value;
        }
        return '';
    };

    const setExtraEnvs = (envs: string) => {
        let extraArgs: StringMapEntryInput[] = state.config?.extraArgs ? [...state.config?.extraArgs] : [];
        const indxOfEnvVars: number = extraArgs.findIndex((entry) => entry.key === ExtraEnvKey) as number;
        const value = { key: ExtraEnvKey, value: envs };
        if (indxOfEnvVars > -1) {
            extraArgs[indxOfEnvVars] = value;
        } else {
            extraArgs = [...extraArgs, value];
        }
        const newState: SourceBuilderState = {
            ...state,
            config: {
                ...state.config,
                extraArgs,
            },
        };
        updateState(newState);
    };

    const retrieveExtraDataHubPlugins = () => {
        const extraArgs: StringMapEntryInput[] = state.config?.extraArgs ? [...state.config?.extraArgs] : [];
        const index: number = extraArgs.findIndex((entry) => entry.key === ExtraPluginKey) as number;
        if (index > -1) {
            return extraArgs[index].value;
        }
        return '';
    };

    const setExtraDataHubPlugins = (plugins: string) => {
        let extraArgs: StringMapEntryInput[] = state.config?.extraArgs ? [...state.config?.extraArgs] : [];
        const indxOfPlugins: number = extraArgs.findIndex((entry) => entry.key === ExtraPluginKey) as number;
        const value = { key: ExtraPluginKey, value: plugins };
        if (indxOfPlugins > -1) {
            extraArgs[indxOfPlugins] = value;
        } else {
            extraArgs = [...extraArgs, value];
        }
        const newState: SourceBuilderState = {
            ...state,
            config: {
                ...state.config,
                extraArgs,
            },
        };
        updateState(newState);
    };

    const retrieveExtraReqs = () => {
        const extraArgs: StringMapEntryInput[] = state.config?.extraArgs ? [...state.config?.extraArgs] : [];
        const index: number = extraArgs.findIndex((entry) => entry.key === ExtraReqKey) as number;
        if (index > -1) {
            return extraArgs[index].value;
        }
        return '';
    };

    const setExtraReqs = (reqs: string) => {
        let extraArgs: StringMapEntryInput[] = state.config?.extraArgs ? [...state.config?.extraArgs] : [];
        const indxOfReqs: number = extraArgs.findIndex((entry) => entry.key === ExtraReqKey) as number;
        const value = { key: ExtraReqKey, value: reqs };
        if (indxOfReqs > -1) {
            extraArgs[indxOfReqs] = value;
        } else {
            extraArgs = [...extraArgs, value];
        }
        const newState: SourceBuilderState = {
            ...state,
            config: {
                ...state.config,
                extraArgs,
            },
        };
        updateState(newState);
    };

    const onClickCreate = (shouldRun?: boolean) => {
        if (state.name !== undefined && state.name.length > 0) {
            submit(shouldRun);
            setSelectedOwnerUrns([]);
        }
    };

    const handleBlur = (event: React.FocusEvent<HTMLInputElement>, setterFunction: (value: string) => void) => {
        const trimmedValue = event.target.value.trim();
        setterFunction(trimmedValue);
    };

    return (
        <>
            <RequiredFieldForm layout="vertical">
                <Form.Item required label={<Text>Name</Text>} style={{ marginBottom: 16 }}>
                    <Typography.Paragraph>Give this data source a name</Typography.Paragraph>
                    <Input
                        data-testid="source-name-input"
                        className="source-name-input"
                        placeholder="My Redshift Source #2"
                        value={state.name}
                        onChange={(event) => setName(event.target.value)}
                        onBlur={(event) => handleBlur(event, setName)}
                    />
                </Form.Item>
                <OwnersSection selectedOwnerUrns={selectedOwnerUrns} setSelectedOwnerUrns={handleOwnerUrnsChange} />
                <Collapse ghost>
                    <Collapse.Panel header={<Typography.Text type="secondary">Advanced</Typography.Text>} key="1">
                        {/* NOTE: Executor ID is OSS-only, used by actions pod */}
                        <Form.Item label={<Typography.Text strong>Executor ID</Typography.Text>}>
                            <Typography.Paragraph>
                                Provide the ID of the executor that should execute this ingestion recipe. This ID is
                                used to route execution requests of the recipe to the executor of the same ID. The
                                built-in DataHub executor ID is &apos;default&apos;. Do not change this unless you have
                                configured a custom executor via actions framework.
                            </Typography.Paragraph>
                            <Input
                                placeholder="default"
                                value={state.config?.executorId || ''}
                                onChange={(event) => setExecutorId(event.target.value)}
                                onBlur={(event) => handleBlur(event, setExecutorId)}
                            />
                        </Form.Item>
                        {isCliVersionEditable ? (
                            <Form.Item label={<Typography.Text strong>CLI Version</Typography.Text>}>
                                <Typography.Paragraph>
                                    Advanced: Provide a custom CLI version to use for ingestion.
                                </Typography.Paragraph>
                                <Input
                                    data-testid="cli-version-input"
                                    className="cli-version-input"
                                    placeholder="(e.g. 0.15.0)"
                                    value={state.config?.version || ''}
                                    onChange={(event) => setVersion(event.target.value)}
                                    onBlur={(event) => handleBlur(event, setVersion)}
                                />
                            </Form.Item>
                        ) : (
                            <Form.Item label={<Typography.Text strong>Use bundled venv</Typography.Text>}>
                                <Typography.Paragraph>
                                    Run from the venv pre-built into the executor image instead of installing a CLI.
                                    Works only for connectors included in the image; others fail with &quot;Bundled
                                    startup venv not found&quot;.
                                </Typography.Paragraph>
                                <Checkbox
                                    data-testid="use-bundled-venv-checkbox"
                                    checked={isBundled}
                                    onChange={(event) => setBundled(event.target.checked)}
                                />
                            </Form.Item>
                        )}
                        <Form.Item label={<Typography.Text strong>Debug Mode</Typography.Text>}>
                            <Typography.Paragraph>
                                Advanced: Turn on debug mode in order to get more verbose logs.
                            </Typography.Paragraph>
                            <Checkbox
                                checked={state.config?.debugMode || false}
                                onChange={(event) => setDebugMode(event.target.checked)}
                            />
                        </Form.Item>
                        <Form.Item label={<Typography.Text strong>Extra Enviroment Variables</Typography.Text>}>
                            <Typography.Paragraph>
                                Advanced: Set extra environment variables to an ingestion execution
                            </Typography.Paragraph>
                            <Input
                                data-testid="extra-args-input"
                                placeholder='{"MY_CUSTOM_ENV": "my_custom_value2"}'
                                value={retrieveExtraEnvs()}
                                onChange={(event) => setExtraEnvs(event.target.value)}
                                onBlur={(event) => handleBlur(event, setExtraEnvs)}
                            />
                        </Form.Item>
                        <Form.Item label={<Typography.Text strong>Extra DataHub plugins</Typography.Text>}>
                            <Typography.Paragraph>
                                Advanced: Set extra DataHub plugins for an ingestion execution
                            </Typography.Paragraph>
                            <Input
                                data-testid="extra-pip-plugin-input"
                                placeholder='["debug"]'
                                value={retrieveExtraDataHubPlugins()}
                                onChange={(event) => setExtraDataHubPlugins(event.target.value)}
                                onBlur={(event) => handleBlur(event, setExtraDataHubPlugins)}
                            />
                        </Form.Item>
                        <Form.Item label={<Typography.Text strong>Extra Pip Libraries</Typography.Text>}>
                            <Typography.Paragraph>
                                Advanced: Add extra pip libraries for an ingestion execution
                            </Typography.Paragraph>
                            <Input
                                data-testid="extra-pip-reqs-input"
                                placeholder='["sqlparse==0.4.3"]'
                                value={retrieveExtraReqs()}
                                onChange={(event) => setExtraReqs(event.target.value)}
                                onBlur={(event) => handleBlur(event, setExtraReqs)}
                            />
                        </Form.Item>
                    </Collapse.Panel>
                </Collapse>
            </RequiredFieldForm>
            <ControlsContainer>
                <Button variant="outline" color="gray" onClick={prev}>
                    Previous
                </Button>
                <ModalButtonContainer>
                    <Button
                        variant="outline"
                        data-testid="ingestion-source-save-button"
                        disabled={!(state.name !== undefined && state.name.length > 0)}
                        onClick={() => onClickCreate(false)}
                    >
                        Save
                    </Button>
                    <Tooltip showArrow={false} title="Save and starting syncing data source">
                        <Button
                            disabled={!(state.name !== undefined && state.name.length > 0)}
                            onClick={() => onClickCreate(true)}
                            data-testid="ingestion-source-save-and-run-button"
                        >
                            Save & Run
                        </Button>
                    </Tooltip>
                </ModalButtonContainer>
            </ControlsContainer>
        </>
    );
};
