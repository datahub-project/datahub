import { Avatar, Icon } from '@components';
import { X } from '@phosphor-icons/react/dist/csr/X';
import React from 'react';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import { AvatarType } from '@components/components/AvatarStack/types';

import { HoverEntityTooltip } from '@app/recommendations/renderer/component/HoverEntityTooltip';
import { HoverCardOwnershipRole } from '@app/sharedV2/hoverCard/EntityHoverCard';
import { AttributionDetails } from '@app/sharedV2/propagation/types';
import { useEmbeddedProfileLinkProps } from '@app/sharedV2/useEmbeddedProfileLinkProps';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { EntityType, OwnerType } from '@types';

const ContentWrapper = styled.div<{ $isProposed?: boolean }>`
    display: inline-flex;
    align-items: center;
    gap: 4px;
    padding: 3px 6px 3px 4px;
    border-radius: 20px;
    border: 1px ${({ $isProposed }) => ($isProposed ? 'dashed' : 'solid')} ${(props) => props.theme.colors.border};

    :hover {
        cursor: pointer;
    }
`;

const NameText = styled.span`
    color: ${(props) => props.theme.colors.text};
    font-weight: 600;
    font-size: 12px;
`;

const StyledIcon = styled(Icon)`
    margin-left: 4px;
`;

interface Props {
    actor?: OwnerType;
    isProposed?: boolean;
    onClose?: (e: any) => void;
    hideLink?: boolean;
    propagationDetails?: AttributionDetails;
    onClick?: () => void;
    hideHoverCard?: boolean;
    /** A role the actor holds on the asset this pill sits on, shown as a section of the hover card. */
    ownershipRole?: HoverCardOwnershipRole;
}

export default function ActorPill({
    actor,
    isProposed,
    onClose,
    hideLink,
    propagationDetails,
    onClick,
    hideHoverCard,
    ownershipRole,
}: Props) {
    const entityRegistry = useEntityRegistry();
    const name = actor && entityRegistry.getDisplayName(actor.type, actor);
    const avatarUrl = (actor && 'editableProperties' in actor && actor.editableProperties?.pictureLink) || undefined;
    const linkProps = useEmbeddedProfileLinkProps();

    if (!actor) return null;

    const avatarType = actor.type === EntityType.CorpGroup ? AvatarType.group : AvatarType.user;

    const PillWrapper: React.ElementType = hideLink ? 'span' : Link;
    const pillLinkProps = hideLink ? {} : { to: entityRegistry.getEntityUrl(actor.type, actor.urn), ...linkProps };

    // The close icon sits inside the link, and often inside a clickable container such as a select.
    const handleClose = (e: React.MouseEvent) => {
        e.preventDefault();
        e.stopPropagation();
        onClose?.(e);
    };

    return (
        <HoverEntityTooltip
            entity={actor}
            canOpen={!hideHoverCard}
            showArrow={false}
            previewContext={{ propagationDetails }}
            ownershipRole={ownershipRole}
        >
            <PillWrapper data-testid={`owner-${actor.urn}`} {...pillLinkProps} onClick={onClick}>
                <ContentWrapper $isProposed={isProposed} data-testid={`${isProposed ? 'proposed-' : ''}owner-${name}`}>
                    <Avatar name={name || ''} imageUrl={avatarUrl} type={avatarType} />
                    <NameText data-testid="owner-name">{name}</NameText>
                    {!isProposed && onClose && (
                        <StyledIcon
                            onClick={handleClose}
                            icon={X}
                            size="sm"
                            color="gray"
                            data-testid={`remove-owner-${actor.urn}`}
                        />
                    )}
                </ContentWrapper>
            </PillWrapper>
        </HoverEntityTooltip>
    );
}
