import { CellHoverWrapper, Table, Text } from '@components';
import { CheckSquare } from '@phosphor-icons/react/dist/csr/CheckSquare';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import type { Column } from '@components/components/Table/types';

import SchemaDescriptionField from '@app/entityV2/dataset/profile/schema/components/SchemaDescriptionField';
import MlFeatureDataTypeIcon from '@app/entityV2/mlFeatureTable/profile/features/MlFeatureDataTypeIcon';
import { useRefetch } from '@app/entityV2/shared/EntityContext';
import TagTermGroup from '@app/sharedV2/tags/TagTermGroup';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useUpdateDescriptionMutation } from '@graphql/mutations.generated';
import { MlFeature, MlFeatureDataType, MlPrimaryKey } from '@types';

const FeaturesContainer = styled.div`
    margin-bottom: 100px;
`;

// antd Typography.Text forced the body text color, so keep the name from taking the link color.
const FeatureName = styled(Text)`
    color: ${(props) => props.theme.colors.text};
`;

// alchemy table cells don't wrap by default; descriptions and tags should.
const WrappingCell = styled.div`
    white-space: normal;
    word-break: break-word;
`;

type FeatureRow = MlFeature | MlPrimaryKey;

type Props = {
    features: Array<MlFeature | MlPrimaryKey>;
};

export default function TableOfMlFeatures({ features }: Props) {
    const refetch = useRefetch();
    const [updateDescription] = useUpdateDescriptionMutation();
    const entityRegistry = useEntityRegistry();
    const { t } = useTranslation('entity.types');
    const { t: tl } = useTranslation('common.labels');

    const defaultColumns: Column<FeatureRow>[] = [
        {
            title: tl('type'),
            key: 'dataType',
            width: '100px',
            alignment: 'left',
            render: (feature) => {
                return <MlFeatureDataTypeIcon dataType={feature.dataType as MlFeatureDataType} />;
            },
        },
    ];

    const [tagHoveredIndex, setTagHoveredIndex] = useState<string | undefined>(undefined);
    const [expandedRows, setExpandedRows] = useState({});

    // Row index isn't passed to cellWrapper, so the hover key is the urn alone (urns are unique per row).
    const onTagTermCell = (content: React.ReactNode, record: FeatureRow) => (
        <CellHoverWrapper
            onMouseEnter={() => {
                setTagHoveredIndex(record.urn);
            }}
            onMouseLeave={() => {
                setTagHoveredIndex(undefined);
            }}
        >
            <WrappingCell>{content}</WrappingCell>
        </CellHoverWrapper>
    );

    const nameColumn: Column<FeatureRow> = {
        title: tl('name'),
        key: 'name',
        width: '100px',
        render: (feature) => (
            <Link to={entityRegistry.getEntityUrl(feature.type, feature.urn)}>
                <FeatureName type="span" weight="semiBold">
                    {feature.name}
                </FeatureName>
            </Link>
        ),
    };

    const descriptionColumn: Column<FeatureRow> = {
        title: tl('description'),
        key: 'description',
        render: (feature, index) => (
            <WrappingCell>
                <SchemaDescriptionField
                    onExpanded={(expanded) => {
                        setExpandedRows((prev) => ({ ...prev, [index]: expanded }));
                    }}
                    expanded={!!expandedRows[index]}
                    description={feature?.editableProperties?.description || feature?.properties?.description || ''}
                    original={feature?.properties?.description}
                    isEdited={!!feature?.editableProperties?.description}
                    onUpdate={(updatedDescription) =>
                        updateDescription({
                            variables: {
                                input: {
                                    description: updatedDescription,
                                    resourceUrn: feature.urn,
                                },
                            },
                        }).then(refetch)
                    }
                />
            </WrappingCell>
        ),
        width: '300px',
    };

    const tagColumn: Column<FeatureRow> = {
        width: '125px',
        title: tl('tags'),
        key: 'tags',
        render: (feature) => (
            <TagTermGroup
                editableTags={feature.tags}
                canRemove
                buttonProps={{ size: 'small' }}
                canAddTag={tagHoveredIndex === feature.urn}
                onOpenModal={() => setTagHoveredIndex(undefined)}
                entityUrn={feature.urn}
                entityType={feature.type}
                refetch={refetch}
            />
        ),
        cellWrapper: onTagTermCell,
    };

    const termColumn: Column<FeatureRow> = {
        width: '125px',
        title: t('shared.termsColumn'),
        key: 'glossaryTerms',
        render: (feature) => (
            <TagTermGroup
                editableGlossaryTerms={feature.glossaryTerms}
                canRemove
                buttonProps={{ size: 'small' }}
                canAddTerm={tagHoveredIndex === feature.urn}
                onOpenModal={() => setTagHoveredIndex(undefined)}
                entityUrn={feature.urn}
                entityType={feature.type}
                refetch={refetch}
            />
        ),
        cellWrapper: onTagTermCell,
    };

    const primaryKeyColumn: Column<FeatureRow> = {
        title: t('mlFeatureTable.primaryKeyColumn'),
        key: 'primaryKey',
        render: (record) => (record.__typename === 'MLPrimaryKey' ? <CheckSquare /> : null),
        width: '50px',
    };

    const allColumns = [...defaultColumns, nameColumn, descriptionColumn, tagColumn, termColumn, primaryKeyColumn];

    return (
        <FeaturesContainer>
            {features && features.length > 0 && (
                <Table<FeatureRow>
                    data-testid="mlmodel-features-table"
                    columns={allColumns}
                    data={features}
                    rowKey={(record) => `${record.dataType}-${record.name}`}
                    isScrollable
                />
            )}
        </FeaturesContainer>
    );
}
