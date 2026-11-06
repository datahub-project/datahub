import { Link as AlchemyLink, EmptyState, Heading, Pill, Table, Tabs } from '@components';
import React, { useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import type { Column } from '@components/components/Table/types';
import { ColorValues } from '@components/theme/config';

import { useBaseEntity } from '@app/entityV2/shared/EntityContext';
import { InfoItem } from '@app/entityV2/shared/components/styled/InfoItem';
import { notEmpty } from '@app/entityV2/shared/utils';
import { TimestampPopover } from '@app/sharedV2/TimestampPopover';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { GetMlModelQuery } from '@graphql/mlModel.generated';
import { EntityType, MlHyperParam, MlMetric } from '@types';

const TabContent = styled.div`
    padding: 16px;
`;

const VerticalStack = styled.div`
    display: flex;
    flex-direction: column;
    gap: 24px;
    width: 100%;
`;

// alchemy table cells don't wrap by default; metric and param values can be long.
const WrappingCell = styled.div`
    white-space: normal;
    word-break: break-word;
`;

const InfoItemContainer = styled.div<{ justifyContent }>`
    display: flex;
    position: relative;
    justify-content: ${(props) => props.justifyContent};
    padding: 0px 2px;
`;

const InfoItemContent = styled.div`
    padding-top: 8px;
    min-width: 100px;
    display: flex;
    flex-wrap: wrap;
    gap: 5px;
`;

const JobLink = styled(Link)`
    color: ${(props) => props.theme.colors.textInformation};
    &:hover {
        text-decoration: underline;
    }
`;

const FormattedJson = styled.pre`
    margin: 0;
    padding: 8px;
    background-color: ${(props) => props.theme.colors.bgSurface};
    border-radius: 4px;
    font-family: 'Monaco', 'Menlo', 'Ubuntu Mono', monospace;
    white-space: pre-wrap;
    word-wrap: break-word;
    line-height: 1.4;
`;

const TruncatedItems = styled.div`
    position: relative;
`;

const ItemsContent = styled.div<{ isExpanded: boolean }>`
    ${({ isExpanded }) =>
        !isExpanded &&
        `
        max-height: 80px;
        overflow: hidden;
    `}
`;

const ReadMoreLink = styled.div`
    display: block;
    margin-top: 4px;
`;

type SignatureRow = Record<string, unknown>;

const renderTypePill = (type: string | object) => {
    if (!type) return '-';
    const typeLabel = typeof type === 'object' && type !== null ? JSON.stringify(type) : String(type);
    return <Pill label={typeLabel} color={ColorValues.gray} variant="filled" clickable={false} />;
};

const renderRequiredPill = (required: boolean | undefined) => {
    if (required === undefined) return '-';
    /* eslint-disable i18next/no-literal-string -- (untranslated-text) boolean pill display label (True/False); programmatic boolean rendering */
    return (
        <Pill
            label={required ? 'True' : 'False'}
            color={required ? ColorValues.blue : ColorValues.red}
            variant="filled"
            clickable={false}
        />
    );
    /* eslint-enable i18next/no-literal-string */
};

const renderDefault = (defaultValue: object) => {
    if (defaultValue === null || defaultValue === undefined) return '-';
    return String(defaultValue);
};

const renderShape = (shape: object) => {
    if (shape === null || shape === undefined) return '-';
    if (Array.isArray(shape)) {
        return `[${shape.join(', ')}]`;
    }
    return String(shape);
};

export default function MLModelSummary() {
    const baseEntity = useBaseEntity<GetMlModelQuery>();
    const model = baseEntity?.mlModel;
    const entityRegistry = useEntityRegistry();
    const [expandedItemsRows, setExpandedItemsRows] = useState<Set<string>>(new Set());
    const { t } = useTranslation('entity.types');
    const { t: tl } = useTranslation('common.labels');
    const { t: tc } = useTranslation('common.actions');
    const { t: ta } = useTranslation('alchemy');

    const propertyTableColumns: Column<MlMetric | MlHyperParam>[] = [
        {
            title: tl('name'),
            key: 'name',
            dataIndex: 'name',
            width: '450px',
        },
        {
            title: t('mlModel.valueColumn'),
            key: 'value',
            render: (record) => <WrappingCell>{record.value}</WrappingCell>,
        },
    ];

    const renderItems = (items: object | null, record: object, index: number) => {
        if (!items) return '-';

        const itemsJson = JSON.stringify(items, null, 2);
        const recordObj = record as Record<string, unknown>;
        const rowKey = `${recordObj?.name || 'item'}-${index}`;
        const isExpanded = expandedItemsRows.has(rowKey);
        const isLong = itemsJson.length > 200;

        if (!isLong) {
            return <FormattedJson>{itemsJson}</FormattedJson>;
        }

        return (
            <TruncatedItems>
                <ItemsContent isExpanded={isExpanded}>
                    <FormattedJson>{itemsJson}</FormattedJson>
                </ItemsContent>
                <ReadMoreLink>
                    <AlchemyLink
                        onClick={(e) => {
                            e.stopPropagation();
                            const newExpanded = new Set(expandedItemsRows);
                            if (isExpanded) {
                                newExpanded.delete(rowKey);
                            } else {
                                newExpanded.add(rowKey);
                            }
                            setExpandedItemsRows(newExpanded);
                        }}
                    >
                        {isExpanded ? tc('showLess') : tc('readMore')}
                    </AlchemyLink>
                </ReadMoreLink>
            </TruncatedItems>
        );
    };

    // Parse signature data and create tabs
    const signatureData = useMemo(() => {
        const customProperties = model?.properties?.customProperties || [];

        type SignatureItem = {
            name?: string;
            type?: string | object;
            required?: boolean;
            items?: object;
            'tensor-spec'?: object;
        };

        type SignatureParameter = {
            name?: string;
            type?: object;
            default?: object;
            shape?: object;
        };

        const transformItem = (item: object, index: number) => {
            const itemObj: SignatureItem = typeof item === 'object' && item !== null ? (item as SignatureItem) : {};
            // Special handling for tensor type
            if (itemObj?.type === 'tensor' && itemObj?.['tensor-spec']) {
                return {
                    name: 'tensor',
                    type: itemObj['tensor-spec'],
                    required: itemObj?.required,
                    items: itemObj?.items,
                };
            }

            return {
                name: itemObj?.name ?? `Item ${index + 1}`,
                type: itemObj?.type ?? '-',
                required: itemObj?.required,
                items: itemObj?.items,
            };
        };

        const transformParameter = (item: object) => {
            const itemObj: SignatureParameter =
                typeof item === 'object' && item !== null ? (item as SignatureParameter) : {};
            return {
                name: itemObj?.name ?? '-',
                type: itemObj?.type ?? '-',
                default: itemObj?.default,
                shape: itemObj?.shape,
            };
        };

        const getSignatureData = (key: string, isParameters = false) => {
            const property = customProperties.find((prop) => prop.key === key);
            if (!property?.value) return null;

            try {
                const parsed = JSON.parse(property.value);

                if (Array.isArray(parsed)) {
                    return isParameters ? parsed.map(transformParameter) : parsed.map(transformItem);
                }

                if (typeof parsed === 'object' && parsed !== null) {
                    if (isParameters) {
                        return Object.entries(parsed).map(([name, value]) => {
                            const valueObj: SignatureParameter =
                                typeof value === 'object' && value !== null ? (value as SignatureParameter) : {};
                            return {
                                name,
                                type: valueObj?.type ?? '-',
                                default: valueObj?.default ?? undefined,
                                shape: valueObj?.shape ?? undefined,
                            };
                        });
                    }
                    return Object.entries(parsed).map(([name, value]) => {
                        const valueObj: SignatureItem =
                            typeof value === 'object' && value !== null ? (value as SignatureItem) : {};
                        return {
                            name,
                            type: valueObj?.type ?? '-',
                            required: valueObj?.required ?? undefined,
                            items: valueObj?.items ?? undefined,
                        };
                    });
                }

                if (isParameters) {
                    return [{ name: key, type: typeof parsed, default: undefined, shape: undefined }];
                }
                return [{ name: key, type: typeof parsed, required: undefined, items: undefined }];
            } catch (e) {
                if (isParameters) {
                    return [{ name: key, type: '-', default: undefined, shape: undefined }];
                }
                return [{ name: key, type: '-', required: undefined, items: undefined }];
            }
        };

        return {
            inputs: getSignatureData('signature.inputs'),
            outputs: getSignatureData('signature.outputs'),
            parameters: getSignatureData('signature.parameters', true),
        };
    }, [model?.properties?.customProperties]);

    const hasSignatureData = Object.values(signatureData).some((data) => data && data.length > 0);

    const signatureTableColumns: Column<SignatureRow>[] = [
        { title: tl('name'), key: 'name', dataIndex: 'name', width: '200px' },
        {
            title: tl('type'),
            key: 'type',
            width: '200px',
            render: (record) => renderTypePill(record.type as string | object),
        },
        {
            title: t('mlModel.requiredColumn'),
            key: 'required',
            width: '100px',
            render: (record) => renderRequiredPill(record.required as boolean | undefined),
        },
        {
            title: t('mlModel.itemsColumn'),
            key: 'items',
            width: '300px',
            render: (record, index) => renderItems(record.items as object | null, record, index),
        },
    ];

    const parametersTableColumns: Column<SignatureRow>[] = [
        { title: tl('name'), key: 'name', dataIndex: 'name', width: '200px' },
        {
            title: tl('type'),
            key: 'type',
            width: '200px',
            render: (record) => renderTypePill(record.type as string | object),
        },
        {
            title: t('mlModel.defaultColumn'),
            key: 'default',
            width: '150px',
            render: (record) => renderDefault(record.default as object),
        },
        {
            title: t('mlModel.shapeColumn'),
            key: 'shape',
            width: '150px',
            render: (record) => renderShape(record.shape as object),
        },
    ];

    const signatureTabs: Array<{ key: string; name: string; component: JSX.Element }> = [];

    if (signatureData.inputs && signatureData.inputs.length > 0) {
        signatureTabs.push({
            key: 'inputs',
            name: t('shared.inputs'),
            component: (
                <Table<SignatureRow>
                    columns={signatureTableColumns}
                    data={signatureData.inputs as SignatureRow[]}
                    isScrollable
                />
            ),
        });
    }

    if (signatureData.outputs && signatureData.outputs.length > 0) {
        signatureTabs.push({
            key: 'outputs',
            name: t('shared.outputs'),
            component: (
                <Table<SignatureRow>
                    columns={signatureTableColumns}
                    data={signatureData.outputs as SignatureRow[]}
                    isScrollable
                />
            ),
        });
    }

    if (signatureData.parameters && signatureData.parameters.length > 0) {
        signatureTabs.push({
            key: 'parameters',
            name: t('mlModel.parametersTab'),
            component: (
                <Table<SignatureRow>
                    columns={parametersTableColumns}
                    data={signatureData.parameters as SignatureRow[]}
                    isScrollable
                />
            ),
        });
    }

    const renderTrainingJobs = () => {
        const trainingJobs =
            model?.trainedBy?.relationships?.map((relationship) => relationship.entity).filter(notEmpty) || [];

        if (trainingJobs.length === 0) return '-';

        return (
            <div>
                {trainingJobs.map((job, index) => {
                    const { urn, name } = job as { urn: string; name?: string };
                    return (
                        <span key={urn}>
                            <JobLink to={entityRegistry.getEntityUrl(EntityType.DataProcessInstance, urn)}>
                                {name || urn}
                            </JobLink>
                            {/* eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) decorative comma join separator */}
                            {index < trainingJobs.length - 1 && ', '}
                        </span>
                    );
                })}
            </div>
        );
    };

    return (
        <TabContent>
            <VerticalStack>
                <Heading type="h3" size="4xl" weight="semiBold">
                    {t('mlModel.modelDetails')}
                </Heading>
                <InfoItemContainer justifyContent="left">
                    <InfoItem title={t('shared.versionLabel')}>
                        <InfoItemContent>{model?.versionProperties?.version?.versionTag}</InfoItemContent>
                    </InfoItem>
                    <InfoItem title={t('mlModel.registeredAt')}>
                        <TimestampPopover
                            timestamp={model?.properties?.created?.time}
                            title={t('mlModel.registeredAt')}
                        />
                    </InfoItem>
                    <InfoItem title={tl('lastModifiedAt')}>
                        <TimestampPopover
                            timestamp={model?.properties?.lastModified?.time}
                            title={tl('lastModifiedAt')}
                        />
                    </InfoItem>
                    <InfoItem title={t('shared.createdBy')}>
                        <InfoItemContent>{model?.properties?.created?.actor || '-'}</InfoItemContent>
                    </InfoItem>
                </InfoItemContainer>
                <InfoItemContainer justifyContent="left">
                    <InfoItem title={t('mlModel.aliases')}>
                        <InfoItemContent>
                            {model?.versionProperties?.aliases?.map((alias) => (
                                <Pill
                                    label={alias.versionTag ?? '-'}
                                    key={alias.versionTag}
                                    color="blue"
                                    clickable={false}
                                />
                            ))}
                        </InfoItemContent>
                    </InfoItem>
                    <InfoItem title={t('mlModel.sourceRun')}>
                        <InfoItemContent>{renderTrainingJobs()}</InfoItemContent>
                    </InfoItem>
                </InfoItemContainer>
                <Heading type="h3" size="4xl" weight="semiBold">
                    {t('mlModel.trainingMetrics')}
                </Heading>
                <Table<MlMetric | MlHyperParam>
                    data-testid="mlmodel-training-metrics-table"
                    columns={propertyTableColumns}
                    data={(model?.properties?.trainingMetrics as MlMetric[] | undefined) ?? []}
                    rowDataTestId={(record) => `mlmodel-metric-row-${record.name}`}
                    emptyState={<EmptyState title={ta('noData')} size="sm" />}
                    isScrollable
                />
                <Heading type="h3" size="4xl" weight="semiBold">
                    {t('mlModel.hyperParameters')}
                </Heading>
                <Table<MlMetric | MlHyperParam>
                    data-testid="mlmodel-hyperparams-table"
                    columns={propertyTableColumns}
                    data={(model?.properties?.hyperParams as MlHyperParam[] | undefined) ?? []}
                    rowDataTestId={(record) => `mlmodel-hyperparam-row-${record.name}`}
                    emptyState={<EmptyState title={ta('noData')} size="sm" />}
                    isScrollable
                />
                {hasSignatureData && (
                    <>
                        <Heading type="h3" size="4xl" weight="semiBold">
                            {t('mlModel.modelSignature')}
                        </Heading>
                        {signatureTabs.length > 0 ? <Tabs tabs={signatureTabs} /> : null}
                    </>
                )}
            </VerticalStack>
        </TabContent>
    );
}
