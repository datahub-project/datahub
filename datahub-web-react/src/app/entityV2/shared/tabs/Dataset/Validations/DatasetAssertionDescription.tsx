import { Button, OverflowText, Popover, Text } from '@components';
import React, { useState } from 'react';
import { Trans, useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { DatasetAssertionLogicModal } from '@app/entityV2/shared/tabs/Dataset/Validations/DatasetAssertionLogicModal';
import { toReadableLocalDateTimeString } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/shared/utils';
import { getFormattedParameterValue } from '@app/entityV2/shared/tabs/Dataset/Validations/assertionUtils';
import { decodeSchemaField } from '@app/lineageV3/utils/columnLineageUtils';

import {
    AssertionRunEvent,
    AssertionStdAggregation,
    AssertionStdOperator,
    AssertionStdParameters,
    DatasetAssertionScope,
    Maybe,
    SchemaFieldRef,
    StringMapEntry,
} from '@types';

// inline-flex keeps the click target to the label, as antd's inline-block Button did
const ViewLogicButton = styled(Button)`
    display: inline-flex;
    padding: 0px;
    margin: 0px;
`;

const BoldText = styled(Text).attrs({ type: 'span', weight: 'semiBold' })`
    color: ${(props) => props.theme.colors.text};
    font-size: inherit;
    line-height: inherit;
    word-break: break-word;
`;

const AssertionDetailsContainer = styled.div`
    display: flex;
    flex-direction: column;
    gap: 5px;
`;

const LastRunSection = styled.div`
    display: flex;
    gap: 5px;
`;

const TypographyContainer = styled.div`
    word-wrap: break-word;
`;

const EllipsisText = styled(OverflowText)`
    white-space: nowrap;
`;

const StyledLastRunText = styled(Text).attrs({ type: 'span' })`
    color: ${(props) => props.theme.colors.text};
    font-size: 10px;
    line-height: inherit;
    display: flex;
    align-items: center;
    word-break: break-word;
`;

/**
 * Type-agnostic props for scope/operator/aggregation-based assertion copy.
 * Callers pass fields from DatasetAssertionInfo or CustomAssertionInfo directly.
 */
export type StructuredAssertionDescriptionProps = {
    description?: string;
    lastEvaluation?: AssertionRunEvent;
    ellipsis?: boolean;
    scope?: Maybe<DatasetAssertionScope>;
    aggregation?: Maybe<AssertionStdAggregation>;
    operator?: Maybe<AssertionStdOperator>;
    fields?: Maybe<Array<SchemaFieldRef>>;
    parameters?: Maybe<AssertionStdParameters>;
    nativeType?: Maybe<string>;
    nativeParameters?: Maybe<Array<StringMapEntry>>;
    logic?: Maybe<string>;
};

// Literal-union key parts. Keeping these as unions (not `string`) lets the composed
// `datasetDescription.${aggregation}.${operator}` key resolve to a finite key union, so the keys stay
// statically checkable once i18next typed resources (i18next.d.ts) are re-enabled.
type AggregationKey =
    | 'columnCount'
    | 'columns'
    | 'schemaNativeColumns'
    | 'rowCount'
    | 'rows'
    | 'uniqueCount'
    | 'uniqueProportion'
    | 'nullCount'
    | 'nullProportion'
    | 'min'
    | 'max'
    | 'mean'
    | 'median'
    | 'stddev'
    | 'columnValues'
    | 'dataset';

type OperatorKey =
    | 'between'
    | 'equalTo'
    | 'contains'
    | 'in'
    | 'notNull'
    | 'greaterThan'
    | 'greaterThanOrEqualTo'
    | 'lessThan'
    | 'lessThanOrEqualTo'
    | 'startsWith'
    | 'endsWith'
    | 'native'
    | 'fallback';

// Shared <Trans> components map; `bold` matches the <bold> tags in the description translation keys.
const boldComponents = { bold: <BoldText /> };

/**
 * Resolves the aggregation portion of the description key, plus the column value(s) it interpolates.
 *
 * The full description key is `datasetDescription.<aggregation>.<operator>` — one complete sentence
 * per (aggregation, operator) pair so translators control word order across the whole phrase rather
 * than across concatenated fragments.
 */
export const getAggregationDescriptor = (
    scope: DatasetAssertionScope | undefined | null,
    aggregation: AssertionStdAggregation | undefined | null,
    fields: Array<SchemaFieldRef> | undefined | null,
): { key: AggregationKey; column?: string; columns?: string } => {
    switch (scope) {
        case DatasetAssertionScope.DatasetSchema:
            switch (aggregation) {
                case AssertionStdAggregation.ColumnCount:
                    return { key: 'columnCount' };
                case AssertionStdAggregation.Columns:
                    return { key: 'columns' };
                case AssertionStdAggregation.Native:
                    return {
                        key: 'schemaNativeColumns',
                        columns: JSON.stringify(fields?.map((field) => decodeSchemaField(field.path)) || []),
                    };
                default:
                    console.error(`Unsupported schema aggregation assertion ${aggregation} provided.`);
                    return { key: 'columns' };
            }
        case DatasetAssertionScope.DatasetRows:
            switch (aggregation) {
                case AssertionStdAggregation.RowCount:
                    return { key: 'rowCount' };
                case AssertionStdAggregation.Native:
                    return { key: 'rows' };
                default:
                    console.error(`Unsupported Dataset Rows Aggregation ${aggregation} provided`);
                    return { key: 'rows' };
            }
        case DatasetAssertionScope.DatasetColumn: {
            let column: string;
            if (!fields?.length) {
                column = 'undefined';
                console.error('Invalid field provided for Dataset Assertion with scope Column: no fields');
            } else {
                column = fields.map((field) => decodeSchemaField(field.path || '')).join(', ');
            }
            switch (aggregation) {
                case AssertionStdAggregation.UniqueCount:
                    return { key: 'uniqueCount', column };
                case AssertionStdAggregation.UniquePropotion:
                    return { key: 'uniqueProportion', column };
                case AssertionStdAggregation.NullCount:
                    return { key: 'nullCount', column };
                case AssertionStdAggregation.NullProportion:
                    return { key: 'nullProportion', column };
                case AssertionStdAggregation.Min:
                    return { key: 'min', column };
                case AssertionStdAggregation.Max:
                    return { key: 'max', column };
                case AssertionStdAggregation.Mean:
                    return { key: 'mean', column };
                case AssertionStdAggregation.Median:
                    return { key: 'median', column };
                case AssertionStdAggregation.Stddev:
                    return { key: 'stddev', column };
                // Native + any other column aggregation: treat the column as a set of values.
                default:
                    return { key: 'columnValues', column };
            }
        }
        default:
            console.error(`Unsupported Dataset Assertion scope ${scope} provided`);
            return { key: 'dataset' };
    }
};

// Resolves the operator portion of the description key.
export const getOperatorKey = (op: AssertionStdOperator | undefined): OperatorKey => {
    switch (op) {
        case AssertionStdOperator.Between:
            return 'between';
        case AssertionStdOperator.EqualTo:
            return 'equalTo';
        case AssertionStdOperator.Contain:
            return 'contains';
        case AssertionStdOperator.In:
            return 'in';
        case AssertionStdOperator.NotNull:
            return 'notNull';
        case AssertionStdOperator.GreaterThan:
            return 'greaterThan';
        case AssertionStdOperator.GreaterThanOrEqualTo:
            return 'greaterThanOrEqualTo';
        case AssertionStdOperator.LessThan:
            return 'lessThan';
        case AssertionStdOperator.LessThanOrEqualTo:
            return 'lessThanOrEqualTo';
        case AssertionStdOperator.StartWith:
            return 'startsWith';
        case AssertionStdOperator.EndWith:
            return 'endsWith';
        case AssertionStdOperator.Native:
            return 'native';
        default:
            return 'fallback';
    }
};

const TOOLTIP_MAX_WIDTH = 440;

// The surrounding Popover already shows the details, so the truncated text gets no tooltip of its own.
function DescriptionText({ ellipsis, children }: { ellipsis?: boolean; children: React.ReactNode }) {
    return ellipsis ? <EllipsisText showTooltip={false}>{children}</EllipsisText> : <Text type="span">{children}</Text>;
}

/**
 * A human-readable description of a structured assertion (legacy DATASET or structured CUSTOM).
 *
 * For example, Column 'X' values are in [1, 2, 3]
 */
export const DatasetAssertionDescription = ({
    description,
    lastEvaluation,
    ellipsis,
    scope,
    aggregation,
    fields,
    operator,
    parameters,
    nativeType,
    nativeParameters,
    logic,
}: StructuredAssertionDescriptionProps) => {
    const { t } = useTranslation('entity.profile.validations');
    const { t: tc } = useTranslation('common.labels');
    const [isLogicVisible, setIsLogicVisible] = useState(false);

    // Build the full-sentence description key from the aggregation + operator dimensions.
    const agg = getAggregationDescriptor(scope, aggregation, fields);
    const operatorKey = getOperatorKey(operator || undefined);
    const descriptionFragment = (
        <>
            {description || (
                <DescriptionText ellipsis={ellipsis}>
                    <Trans
                        t={t}
                        i18nKey={`datasetDescription.${agg.key}.${operatorKey}`}
                        values={{
                            column: agg.column ?? '',
                            columns: agg.columns ?? '',
                            value: getFormattedParameterValue(parameters?.value),
                            minValue: getFormattedParameterValue(parameters?.minValue),
                            maxValue: getFormattedParameterValue(parameters?.maxValue),
                            nativeType: nativeType ?? '',
                            operator: operator ?? '',
                        }}
                        components={boldComponents}
                    />
                </DescriptionText>
            )}
        </>
    );

    return (
        <Popover
            overlayStyle={{ maxWidth: TOOLTIP_MAX_WIDTH }}
            title={<BoldText>{tc('details')}</BoldText>}
            content={
                <>
                    <AssertionDetailsContainer>
                        {lastEvaluation?.lastObservedMillis && (
                            <LastRunSection>
                                <BoldText>{t('datasetDescription.popover.reported')}</BoldText>
                                <StyledLastRunText>
                                    {lastEvaluation?.lastObservedMillis &&
                                        toReadableLocalDateTimeString(lastEvaluation.lastObservedMillis)}
                                </StyledLastRunText>
                            </LastRunSection>
                        )}
                        <TypographyContainer>
                            <div>
                                <BoldText>{t('datasetDescription.popover.type')}</BoldText>: {nativeType || tc('na')}
                            </div>
                            {nativeParameters?.map((parameter) => (
                                <div key={parameter.key}>
                                    <BoldText>{parameter.key}</BoldText>: {parameter.value}
                                </div>
                            ))}
                        </TypographyContainer>
                    </AssertionDetailsContainer>
                </>
            }
        >
            <div>{descriptionFragment}</div>
            {logic && (
                <div>
                    <ViewLogicButton onClick={() => setIsLogicVisible(true)} variant="link">
                        {t('datasetDescription.popover.viewLogic')}
                    </ViewLogicButton>
                </div>
            )}
            <DatasetAssertionLogicModal
                logic={logic || tc('na')}
                visible={isLogicVisible}
                onClose={() => setIsLogicVisible(false)}
            />
        </Popover>
    );
};
