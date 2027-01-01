import React from 'react';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import SchemaFieldParentLine from '@app/entityV2/schemaField/preview/SchemaFieldParentLine';
import { SchemaFieldParentName } from '@app/entityV2/schemaField/utils';
import { HoverEntityTooltip } from '@app/recommendations/renderer/component/HoverEntityTooltip';
import DisplayName from '@app/searchV2/autoCompleteV2/components/DisplayName';
import EntityIcon from '@app/searchV2/autoCompleteV2/components/icon/EntityIcon';
import Matches from '@app/searchV2/autoCompleteV2/components/matches/Matches';
import EntitySubtitle from '@app/searchV2/autoCompleteV2/components/subtitle/EntitySubtitle';
import { VARIANT_STYLES } from '@app/searchV2/autoCompleteV2/constants';
import { EntityItemVariant } from '@app/searchV2/autoCompleteV2/types';
import { getEntityDisplayType } from '@app/searchV2/autoCompleteV2/utils';
import { useGetModalLinkProps } from '@app/sharedV2/modals/useGetModalLinkProps';
import { useShowSchemaFieldParentInSearch } from '@app/useAppConfig';
import { Text } from '@src/alchemy-components';
import { useEntityRegistry } from '@src/app/useEntityRegistry';
import { Entity, EntityType, MatchedField, SchemaFieldEntity } from '@src/types.generated';

const Container = styled.div<{
    $navigateOnlyOnNameClick?: boolean;
    $padding?: string;
}>`
    display: flex;
    flex-direction: row;
    align-items: center;
    justify-content: space-between;
    padding: ${(props) => (props.$padding ? props.$padding : '8px 13px 8px 8px')};
    gap: 8px;

    ${(props) =>
        !props.$navigateOnlyOnNameClick &&
        `
            :hover {
                cursor: pointer;
            }
        `}
`;

// FYI: this hovering dependent on Container can't be applied by condition inside of styled component
// so we have this separated version with hover

// On container hover
const DisplayNameHoverFromContainer = styled(DisplayName)`
    ${Container}:hover & {
        text-decoration: underline;
    }
`;

// On self (name) hover only
const DisplayNameHoverFromSelf = styled(DisplayName)`
    &:hover {
        text-decoration: underline;
        cursor: pointer;
    }
`;

const DisplayNameWrapper = styled.div`
    white-space: nowrap;
    color: ${(props) => props.theme.colors.text};
    line-height: 20px;

    a {
        color: inherit;
    }

    & span,
    & div {
        line-height: inherit;
    }
`;

const SubtitleAndMatchesWrapper = styled.div`
    color: ${(props) => props.theme.colors.textSecondary};
    line-height: 18px;

    & > div {
        line-height: inherit;
    }

    &:empty {
        display: none;
    }
`;

const ContentContainer = styled.div`
    display: flex;
    flex-direction: row;
    align-items: center;
    gap: 16px;
    overflow: hidden;
`;

const DescriptionContainer = styled.div`
    display: flex;
    flex-direction: column;
    gap: 0;
    overflow: hidden;
    width: 100%;
`;

const IconContainer = styled.div<{ $variant?: EntityItemVariant }>`
    display: flex;
    align-items: ${(props) => {
        switch (props.$variant) {
            case 'searchBar':
                return 'flex-start';
            default:
                return 'center';
        }
    }};
    justify-content: center;
    width: 32px;
`;

const TypeContainer = styled.div`
    display: flex;
    align-items: center;
    white-space: nowrap;
    color: ${(props) => props.theme.colors.textSecondary};
`;

const Icons = styled.div`
    display: flex;
    align-items: center;
    gap: 8px;
`;

interface EntityAutocompleteItemProps {
    entity: Entity;
    query?: string;
    siblings?: Entity[];
    matchedFields?: MatchedField[];
    variant?: EntityItemVariant;
    customDetailsRenderer?: (entity: Entity) => React.ReactNode;
    customIconRenderer?: () => React.ReactNode;
    navigateOnlyOnNameClick?: boolean;
    dragIconRenderer?: () => React.ReactNode;
    hideSubtitle?: boolean;
    hideType?: boolean;
    hideMatches?: boolean;
    padding?: string;
    onClick?: () => void;
    customHoverEntityName?: (entity: Entity, children: React.ReactNode) => React.ReactNode;
    customOnEntityClick?: (entity: Entity) => void;
    dataTestId?: string;
}

export default function AutoCompleteEntityItem({
    entity,
    query,
    siblings,
    matchedFields,
    variant,
    customDetailsRenderer,
    customIconRenderer,
    navigateOnlyOnNameClick,
    dragIconRenderer,
    hideSubtitle,
    hideType,
    hideMatches,
    padding,
    onClick,
    customHoverEntityName,
    customOnEntityClick,
    dataTestId,
}: EntityAutocompleteItemProps) {
    const entityRegistry = useEntityRegistry();
    const linkProps = useGetModalLinkProps();
    const showSchemaFieldParent = useShowSchemaFieldParentInSearch();

    const displayName = entityRegistry.getDisplayName(entity.type, entity);
    const displayType = getEntityDisplayType(entity, entityRegistry);
    const variantProps = VARIANT_STYLES.get(variant ?? 'default');

    const DisplayNameHoverComponent = navigateOnlyOnNameClick
        ? DisplayNameHoverFromSelf
        : DisplayNameHoverFromContainer;

    let displayNameContent;

    if (customOnEntityClick) {
        displayNameContent = (
            <div
                role="button"
                tabIndex={0}
                onClick={() => customOnEntityClick(entity)}
                onKeyDown={(e) => {
                    if (e.key === 'Enter' || e.key === ' ') {
                        customOnEntityClick(entity);
                    }
                }}
            >
                <DisplayNameHoverComponent
                    displayName={displayName}
                    highlight={query}
                    weight={variantProps?.nameWeight}
                    fontSize={variantProps?.nameFontSize}
                />
            </div>
        );
    } else if (variantProps?.nameCanBeHovered) {
        displayNameContent = (
            <Link to={entityRegistry.getEntityUrl(entity.type, entity.urn)} {...linkProps}>
                <DisplayNameHoverComponent
                    displayName={displayName}
                    highlight={query}
                    weight={variantProps?.nameWeight}
                    fontSize={variantProps?.nameFontSize}
                />
            </Link>
        );
    } else {
        displayNameContent = (
            <DisplayName
                displayName={displayName}
                highlight={query}
                weight={variantProps?.nameWeight}
                fontSize={variantProps?.nameFontSize}
                showNameTooltipIfTruncated
            />
        );
    }

    // Only the search bar: its rows navigate. Pickers that reuse this row select on click, and the line's
    // links would take the click from them.
    if (showSchemaFieldParent && variant === 'searchBar' && entity.type === EntityType.SchemaField) {
        const field = entity as SchemaFieldEntity;
        displayNameContent = (
            <>
                {displayNameContent}
                <SchemaFieldParentLine
                    fieldPath={displayName}
                    rawFieldPath={field.fieldPath}
                    parent={field.parent as SchemaFieldParentName}
                    surface="autocomplete"
                />
            </>
        );
    }

    return (
        <Container
            $navigateOnlyOnNameClick={navigateOnlyOnNameClick}
            $padding={padding}
            onClick={onClick}
            data-testid={dataTestId}
        >
            <ContentContainer>
                {dragIconRenderer ? (
                    <Icons>
                        {dragIconRenderer()}
                        <IconContainer $variant={variant}>
                            {customIconRenderer ? (
                                customIconRenderer()
                            ) : (
                                <EntityIcon entity={entity} siblings={siblings} />
                            )}
                        </IconContainer>
                    </Icons>
                ) : (
                    <IconContainer $variant={variant}>
                        {customIconRenderer ? customIconRenderer() : <EntityIcon entity={entity} siblings={siblings} />}
                    </IconContainer>
                )}

                <DescriptionContainer>
                    {customHoverEntityName ? (
                        customHoverEntityName(entity, <DisplayNameWrapper>{displayNameContent}</DisplayNameWrapper>)
                    ) : (
                        <HoverEntityTooltip
                            placement="bottom"
                            entity={entity}
                            showArrow={false}
                            canOpen={variantProps?.showEntityPopover}
                        >
                            <DisplayNameWrapper>{displayNameContent}</DisplayNameWrapper>
                        </HoverEntityTooltip>
                    )}

                    {(!hideSubtitle || !hideMatches) && (
                        <SubtitleAndMatchesWrapper>
                            {!hideSubtitle && <EntitySubtitle entity={entity} />}

                            {!hideMatches && (
                                <Matches
                                    matchedFields={matchedFields}
                                    entity={entity}
                                    query={query}
                                    displayName={displayName}
                                />
                            )}
                        </SubtitleAndMatchesWrapper>
                    )}
                </DescriptionContainer>
            </ContentContainer>

            {!hideType && (
                <TypeContainer>
                    {customDetailsRenderer ? customDetailsRenderer(entity) : <Text size="sm">{displayType}</Text>}
                </TypeContainer>
            )}
        </Container>
    );
}
