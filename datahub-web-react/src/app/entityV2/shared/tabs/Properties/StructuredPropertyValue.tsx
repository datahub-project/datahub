import { ArrowSquareOut } from '@phosphor-icons/react/dist/csr/ArrowSquareOut';
import React from 'react';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import EntityIcon from '@app/entityV2/shared/components/styled/EntityIcon';
import CompactMarkdownViewer from '@app/entityV2/shared/tabs/Documentation/components/CompactMarkdownViewer';
import { ValueColumnData } from '@app/entityV2/shared/tabs/Properties/types';
import HoverCardAttributionDetails from '@app/sharedV2/propagation/HoverCardAttributionDetails';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { MatchText, OverflowText, Text, Tooltip } from '@src/alchemy-components';
import { FontSizeOptions } from '@src/alchemy-components/theme/config';
import { getSchemaFieldParentLink } from '@src/app/entityV2/schemaField/utils';
import { CompactEntityNameComponent } from '@src/app/recommendations/renderer/component/CompactEntityNameComponent';
import ActorPill from '@src/app/sharedV2/owners/ActorPill';
import { DataProductLink } from '@src/app/sharedV2/tags/DataProductLink';
import { DomainLink } from '@src/app/sharedV2/tags/DomainLink';
import TagLink from '@src/app/sharedV2/tags/TagLink';
import Term from '@src/app/sharedV2/tags/term/Term';
import {
    DataProduct,
    Domain,
    Entity,
    EntityType,
    GlossaryTerm,
    MetadataAttribution,
    OwnerType,
    Tag,
} from '@src/types.generated';

const ValueText = styled(Text)<{ $isProposed?: boolean }>`
    display: block;
    width: 100%;
    ${(props) =>
        props.$isProposed &&
        `
            :hover {
                cursor: pointer;
        }
        `}
    word-break: break-word;
`;

const StyledIcon = styled(ArrowSquareOut)`
    margin-left: 6px;
`;

const IconWrapper = styled.span`
    margin-right: 4px;
    display: flex;
`;

const EntityWrapper = styled.div<{ $isProposed?: boolean }>`
    display: flex;
    align-items: center;
    ${(props) =>
        props.$isProposed &&
        `
    border: 1px dashed ${props.theme.colors.border};
    padding: 2px 4px;
    margin: 2px 0;
    border-radius: 200px;
    background-color: ${props.theme.colors.bg};
    `}
`;

const BorderedContainer = styled.div<{ $isProposed?: boolean; $isStraightBorder?: boolean }>`
    ${(props) =>
        props.$isProposed &&
        `
        display: inline-flex;
        border: 1px dashed ${props.theme.colors.border};
        padding: 2px 6px;
        margin: 2px 0;
        border-radius:  ${props.$isStraightBorder ? '8px' : '200px'};
        background-color: ${props.theme.colors.bg};
        max-width: 100%;
        `}
`;

const Container = styled.div`
    display: inline-flex;
    max-width: 100%;
    width: 100%;
`;

const ViewerContainer = styled.div`
    max-width: calc(100% - 16px);
`;

const EntityNameText = styled(OverflowText)`
    white-space: nowrap;
`;

// With `ellipsis`, truncates and shows the full name in a tooltip when it overflows.
const EntityName = ({ children, ellipsis }: { children: string; ellipsis?: { tooltip: boolean } }) =>
    ellipsis ? <EntityNameText text={children} /> : <Text type="span">{children}</Text>;

const HighlightedValue = styled.span`
    line-height: 1.5;
    text-wrap: wrap;
`;

// Maps the pixel `size` callers pass onto the nearest alchemy font size.
function getTextSize(size: number): FontSizeOptions {
    if (size <= 10) return 'xs';
    if (size <= 12) return 'sm';
    if (size <= 14) return 'md';
    return 'lg';
}

interface Props {
    value: ValueColumnData;
    isRichText?: boolean;
    filterText?: string;
    truncateText?: boolean;
    isFieldColumn?: boolean;
    size?: number;
    hydratedEntityMap?: Record<string, Entity>;
    dataTestId?: string;
    attribution?: MetadataAttribution | null;
}

export default function StructuredPropertyValue({
    value,
    isRichText,
    filterText,
    truncateText,
    isFieldColumn,
    size = 12,
    hydratedEntityMap,
    dataTestId,
    attribution,
}: Props) {
    const entityRegistry = useEntityRegistry();

    const getEntityLink = (entity: Entity) =>
        entity.type === EntityType.SchemaField
            ? getSchemaFieldParentLink(entity.urn)
            : entityRegistry.getEntityUrl(entity.type, entity.urn);

    let valueEntityRender = <></>;
    if (value.entity) {
        const entityToRender = hydratedEntityMap?.[value.entity.urn] || value.entity;
        const isUserOrGroup =
            entityToRender.type === EntityType.CorpUser || entityToRender.type === EntityType.CorpGroup;

        const hydratedEntity = hydratedEntityMap?.[value.entity.urn];

        if (isUserOrGroup) {
            valueEntityRender = <ActorPill actor={entityToRender as OwnerType} />;
        } else if (hydratedEntity?.type === EntityType.Tag) {
            valueEntityRender = <TagLink tag={hydratedEntity as Tag} />;
        } else if (hydratedEntity?.type === EntityType.GlossaryTerm) {
            valueEntityRender = (
                <Term term={{ term: hydratedEntity as GlossaryTerm, associatedUrn: hydratedEntity.urn }} />
            );
        } else if (hydratedEntity?.type === EntityType.Domain) {
            valueEntityRender = <DomainLink domain={hydratedEntity as Domain} />;
        } else if (hydratedEntity?.type === EntityType.DataProduct) {
            valueEntityRender = <DataProductLink dataProduct={hydratedEntity as DataProduct} />;
        } else if (hydratedEntity) {
            valueEntityRender = <CompactEntityNameComponent entity={hydratedEntity} showFullTooltip />;
        } else {
            valueEntityRender = (
                <EntityWrapper>
                    <IconWrapper>
                        <EntityIcon entity={value.entity} size={size} />
                    </IconWrapper>
                    <EntityName ellipsis={{ tooltip: true }}>
                        {entityRegistry.getDisplayName(value.entity.type, value.entity)}
                    </EntityName>
                    <Link to={getEntityLink(value.entity)} target="_blank" rel="noopener noreferrer">
                        <StyledIcon size={12} />
                    </Link>
                </EntityWrapper>
            );
        }
    }

    const tooltipContent = (
        <div>
            <Text type="span">{value.value?.toString()}</Text>
            <HoverCardAttributionDetails propagationDetails={{ attribution }} />
        </div>
    );

    return (
        <Tooltip placement="topLeft" title={!value.entity && !!attribution && tooltipContent}>
            <ValueText type="span" size={getTextSize(size)} color="textSecondary" data-testid={dataTestId}>
                {value.entity ? (
                    valueEntityRender
                ) : (
                    <BorderedContainer $isStraightBorder={isRichText && !isFieldColumn}>
                        {isRichText ? (
                            <Container>
                                <ViewerContainer>
                                    <CompactMarkdownViewer
                                        content={value.value?.toString() ?? ''}
                                        lineLimit={isFieldColumn ? 1 : undefined}
                                        hideShowMore={isFieldColumn}
                                        scrollableY={!isFieldColumn}
                                        hideTooltip={!!attribution}
                                    />
                                </ViewerContainer>
                            </Container>
                        ) : (
                            <>
                                {truncateText ? (
                                    <EntityNameText showTooltip={!attribution} showArrow={false}>
                                        {value.value?.toString() || <div style={{ minHeight: 22 }} />}
                                    </EntityNameText>
                                ) : (
                                    <HighlightedValue>
                                        {value.value?.toString() ? (
                                            <MatchText
                                                type="span"
                                                size="inherit"
                                                text={value.value.toString()}
                                                highlight={filterText || ''}
                                            />
                                        ) : (
                                            <div style={{ minHeight: 22 }} />
                                        )}
                                    </HighlightedValue>
                                )}
                            </>
                        )}
                    </BorderedContainer>
                )}
            </ValueText>
        </Tooltip>
    );
}
