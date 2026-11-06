import React from 'react';
import { Link } from 'react-router-dom';
import styled, { CSSObject } from 'styled-components';

import { GenericEntityProperties } from '@app/entityV2/shared/types';
import GlossaryEntityIcon from '@app/glossaryV2/GlossaryEntityIcon';
import GlossaryTermPill from '@app/glossaryV2/GlossaryTermPill';
import { getGlossaryTermColor, useGenerateGlossaryColorFromPalette } from '@app/glossaryV2/colorUtils';
import { HoverEntityTooltip } from '@app/recommendations/renderer/component/HoverEntityTooltip';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { IconStyleType } from '@src/app/entityV2/Entity';
import { DeprecationIcon } from '@src/app/entityV2/shared/components/styled/DeprecationIcon';
import PlatformHeaderIcons from '@src/app/entityV2/shared/containers/profile/header/PlatformContent/PlatformHeaderIcons';
import { getEntityPlatforms } from '@src/app/entityV2/shared/containers/profile/header/utils';
import HealthIcon from '@src/app/previewV2/HealthIcon';
import { useEmbeddedProfileLinkProps } from '@src/app/sharedV2/useEmbeddedProfileLinkProps';

import { Entity, EntityType, GlossaryNode, GlossaryTerm } from '@types';

const Container = styled.div<{ showHover: boolean; entity: GenericEntityProperties }>`
    display: flex;
    justify-content: space-between;
    align-items: center;

    overflow: hidden;
    border-radius: 8px;
    cursor: pointer;
    width: ${(props) => props.entity.type === EntityType.GlossaryTerm && 'fit-content'};

    :hover {
        ${(props) => props.showHover && `background-color: ${props.theme.colors.bgHover};`}
    }

    > a {
        margin: ${(props) => props.entity.type === EntityType.GlossaryTerm && '0px'};
    }
`;

const IconWrapper = styled.div`
    padding: 0px 4px;
    display: flex;
    align-items: center;
    justify-content: center;
`;

const LinkButton = styled(Link)<{ $includePadding: boolean }>`
    padding: ${(props) => (props.$includePadding ? '2px 4px' : '0px')};
    height: auto;
    margin: 4px 0px 4px 0px;
    max-width: 100%; /* Ensure the grid container does not exceed its parent's width */
    overflow-x: hidden;
    width: 100%;

    &&& {
        display: flex;
        align-items: center;
        gap: 4px;
    }
`;

const DisplayNameText = styled.span`
    color: ${(props) => props.theme.colors.textSecondary};
    font-family: Mulish;
    font-size: 12px;
    font-style: normal;
    font-weight: 600;
    line-height: normal;

    overflow: hidden;
    text-overflow: ellipsis;
`;

const GlossaryIconWrapper = styled.div`
    display: flex;
    align-items: center;
    justify-content: center;
    padding: 0px 4px;
`;

type Props = {
    entity: GenericEntityProperties | null;
    styles?: CSSObject;
    displayTextStyle?: CSSObject;
    render?: (entity: GenericEntityProperties) => React.ReactNode;
    onClick?: (e) => void;
    showHealthIcon?: boolean;
    showDeprecatedIcon?: boolean;
};

export const EntityLink = ({
    entity,
    styles,
    render,
    displayTextStyle,
    onClick,
    showHealthIcon = false,
    showDeprecatedIcon = true,
}: Props) => {
    const entityRegistry = useEntityRegistry();
    const linkProps = useEmbeddedProfileLinkProps();
    const generateGlossaryColor = useGenerateGlossaryColorFromPalette();

    if (!entity?.urn || !entity.type) return null;

    const displayName = entityRegistry.getDisplayName(entity.type, entity);

    const getPlatformIcon = (entityData: GenericEntityProperties) => {
        if (entityData.type === EntityType.GlossaryTerm || entityData.type === EntityType.GlossaryNode) {
            return (
                <GlossaryIconWrapper>
                    <GlossaryEntityIcon
                        entity={entity as unknown as GlossaryTerm | GlossaryNode}
                        size={24}
                        iconSize={14}
                    />
                </GlossaryIconWrapper>
            );
        }
        const { platform, platforms } = getEntityPlatforms(entityData.type || null, entityData);
        return platform || !!platforms?.length ? (
            <PlatformHeaderIcons
                platform={platform || undefined}
                platforms={platforms || undefined}
                size={17}
                styles={{
                    padding: '4px',
                    borderRadius: '8px',
                    ...styles,
                }}
            />
        ) : (
            <IconWrapper>{entityRegistry.getIcon(entity.type as EntityType, 18, IconStyleType.ACCENT)}</IconWrapper>
        );
    };

    return (
        <Container showHover={!render} entity={entity}>
            {render ? (
                render(entity)
            ) : (
                <>
                    <HoverEntityTooltip entity={entity as Entity} showArrow={false} placement="bottom">
                        <LinkButton
                            $includePadding={entity.type !== EntityType.GlossaryTerm}
                            to={!onClick ? entityRegistry.getEntityUrl(entity.type, entity.urn) : undefined}
                            onClick={onClick}
                            {...linkProps}
                        >
                            {entity.type === EntityType.GlossaryTerm ? (
                                <GlossaryTermPill
                                    name={displayName}
                                    color={getGlossaryTermColor(entity as GlossaryTerm, generateGlossaryColor)}
                                    clickable
                                />
                            ) : (
                                <>
                                    {getPlatformIcon(entity)}
                                    <DisplayNameText style={{ ...displayTextStyle }}>{displayName}</DisplayNameText>
                                </>
                            )}
                        </LinkButton>
                    </HoverEntityTooltip>
                    {entity?.deprecation?.deprecated && showDeprecatedIcon ? (
                        <IconWrapper>
                            <DeprecationIcon
                                urn={entity?.urn}
                                deprecation={entity?.deprecation}
                                showUndeprecate={false}
                                showText={false}
                            />
                        </IconWrapper>
                    ) : null}
                    {entity?.health && showHealthIcon ? (
                        <IconWrapper>
                            <HealthIcon
                                urn={entity?.urn}
                                health={entity.health}
                                baseUrl={entityRegistry.getEntityUrl(entity.type, entity.urn)}
                            />
                        </IconWrapper>
                    ) : null}
                </>
            )}
        </Container>
    );
};
