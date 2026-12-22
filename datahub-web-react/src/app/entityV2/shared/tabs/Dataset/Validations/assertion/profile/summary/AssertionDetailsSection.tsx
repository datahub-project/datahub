import { Icon } from '@components';
import { Code } from '@phosphor-icons/react/dist/csr/Code';
import { Info } from '@phosphor-icons/react/dist/csr/Info';
import { ListBullets } from '@phosphor-icons/react/dist/csr/ListBullets';
import { Collapse } from 'antd';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import ValuesColumn from '@app/entityV2/shared/tabs/Properties/ValuesColumn';
import { PropertyRow } from '@app/entityV2/shared/tabs/Properties/types';
import { getStructuredPropertyRows } from '@app/entityV2/shared/tabs/Properties/useStructuredProperties';
import { TabRenderType } from '@app/entityV2/shared/types';

import { Assertion, AssertionType } from '@types';

const { Panel } = Collapse;

const StyledCollapse = styled(Collapse)`
    background: ${(props) => props.theme.colors.bgSurface};
    border-radius: 8px;
    margin-bottom: 16px;

    .ant-collapse-header {
        font-weight: 600;
        color: ${(props) => props.theme.colors.text};
    }

    .ant-collapse-content-box {
        padding: 16px;
    }
`;

const SectionTitle = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
`;

const LogicContainer = styled.div`
    background: ${(props) => props.theme.colors.bgSurface};
    border-radius: 6px;
    padding: 16px;
    overflow-x: auto;
    max-height: 400px;
    overflow-y: auto;

    pre {
        margin: 0;
        white-space: pre-wrap;
        word-wrap: break-word;
    }

    code {
        color: ${(props) => props.theme.colors.text};
        font-family: 'Monaco', 'Menlo', 'Ubuntu Mono', monospace;
        font-size: 12px;
        line-height: 1.5;
    }
`;

const PropertiesContainer = styled.div`
    background: ${(props) => props.theme.colors.bgSurface};
    border-radius: 6px;
    padding: 16px;
    overflow-x: auto;
    max-height: 300px;
    overflow-y: auto;

    pre {
        margin: 0;
        white-space: pre-wrap;
        word-wrap: break-word;
        font-family: 'Monaco', 'Menlo', 'Ubuntu Mono', monospace;
        font-size: 12px;
        line-height: 1.5;
        color: ${(props) => props.theme.colors.text};
    }
`;

const StructuredPropertyItem = styled.div`
    &:not(:last-child) {
        margin-bottom: 12px;
    }
`;

const StructuredPropertyName = styled.div`
    font-weight: 600;
    color: ${(props) => props.theme.colors.text};
    margin-bottom: 4px;
`;

type Props = {
    assertion: Assertion;
};

/**
 * Extract logic/SQL from the assertion based on its type.
 */
export function getLogicFromAssertion(assertion: Assertion): string | null {
    const info = assertion?.info;
    if (!info) return null;

    switch (info.type) {
        case AssertionType.Custom:
            return info.customAssertion?.logic || null;
        case AssertionType.Dataset:
            return info.datasetAssertion?.logic || null;
        case AssertionType.Sql:
            return info.sqlAssertion?.statement || null;
        default:
            return null;
    }
}

/**
 * Structured property rows to show for the assertion, leaving out properties marked hidden, as the
 * Properties tab of other entities does.
 */
export function getAssertionStructuredPropertyRows(assertion: Assertion): PropertyRow[] {
    return getStructuredPropertyRows({ structuredProperties: assertion?.structuredProperties }).filter(
        (row) => !row.structuredProperty?.settings?.isHidden,
    );
}

export function hasAssertionDetails(assertion: Assertion): boolean {
    return (
        !!getLogicFromAssertion(assertion) ||
        !!assertion?.info?.customProperties?.length ||
        getAssertionStructuredPropertyRows(assertion).length > 0
    );
}

/**
 * Collapsible section showing assertion logic (SQL), custom properties and structured properties.
 * Adapted from community contribution https://github.com/datahub-project/datahub/pull/16030.
 */
export const AssertionDetailsSection = ({ assertion }: Props) => {
    const { t } = useTranslation('entity.profile.validations');
    const info = assertion?.info;
    const logic = getLogicFromAssertion(assertion);

    const customProperties = info?.customProperties;
    const hasCustomProperties = !!customProperties && customProperties.length > 0;

    const customPropertiesObject = hasCustomProperties
        ? customProperties.reduce(
              (acc, prop) => {
                  acc[prop.key] = prop.value ?? '';
                  return acc;
              },
              {} as Record<string, string>,
          )
        : null;

    const structuredPropertyRows = getAssertionStructuredPropertyRows(assertion);

    if (!hasAssertionDetails(assertion)) {
        return null;
    }

    const defaultActiveKeys: string[] = [];
    if (logic) defaultActiveKeys.push('logic');
    if (structuredPropertyRows.length > 0) defaultActiveKeys.push('structuredProperties');

    return (
        <StyledCollapse defaultActiveKey={defaultActiveKeys} expandIconPosition="end">
            {logic && (
                <Panel
                    header={
                        <SectionTitle>
                            <Icon icon={Code} size="md" />
                            <span>{t('assertionSummary.detailsLogicTitle')}</span>
                        </SectionTitle>
                    }
                    key="logic"
                >
                    <LogicContainer>
                        <pre>
                            <code>{logic}</code>
                        </pre>
                    </LogicContainer>
                </Panel>
            )}
            {hasCustomProperties && (
                <Panel
                    header={
                        <SectionTitle>
                            <Icon icon={Info} size="md" />
                            <span>{t('assertionSummary.detailsCustomPropertiesTitle')}</span>
                        </SectionTitle>
                    }
                    key="properties"
                >
                    <PropertiesContainer>
                        <pre>{JSON.stringify(customPropertiesObject, null, 2)}</pre>
                    </PropertiesContainer>
                </Panel>
            )}
            {structuredPropertyRows.length > 0 && (
                <Panel
                    header={
                        <SectionTitle>
                            <Icon icon={ListBullets} size="md" />
                            <span>{t('assertionSummary.detailsStructuredPropertiesTitle')}</span>
                        </SectionTitle>
                    }
                    key="structuredProperties"
                >
                    {structuredPropertyRows.map((row) => (
                        <StructuredPropertyItem
                            key={row.qualifiedName}
                            data-testid={`assertion-structured-property-${row.qualifiedName}`}
                        >
                            <StructuredPropertyName>{row.displayName}</StructuredPropertyName>
                            <ValuesColumn
                                propertyRow={row}
                                renderType={TabRenderType.COMPACT}
                                scopeKey={assertion.urn}
                            />
                        </StructuredPropertyItem>
                    ))}
                </Panel>
            )}
        </StyledCollapse>
    );
};
