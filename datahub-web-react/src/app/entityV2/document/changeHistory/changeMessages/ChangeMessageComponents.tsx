import { Sparkle } from '@phosphor-icons/react/dist/csr/Sparkle';
import React from 'react';
import { Trans, useTranslation } from 'react-i18next';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import { useParentDocumentTitle } from '@app/entityV2/document/changeHistory/hooks/useParentDocumentTitle';
import { isSystemActor } from '@app/entityV2/document/changeHistory/utils/changeUtils';
import { useGetEntities } from '@app/sharedV2/useGetEntities';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { Icon, Text } from '@src/alchemy-components';

import { DocumentChangeType, EntityType } from '@types';

const ActionText = styled(Text).attrs({ type: 'div', size: 'md', color: 'text', lineHeight: 'sm' })`
    overflow-wrap: break-word;
`;

const ActorName = styled(Text).attrs({ type: 'span', size: 'inherit', weight: 'bold' })`
    line-height: inherit;
    display: inline-flex;
    align-items: center;
    gap: 4px;
`;

const ClickableText = styled(Link)`
    font-weight: bold;
    color: ${(props) => props.theme.colors.text};
    text-decoration: none;
    cursor: pointer;

    &:hover {
        text-decoration: underline;
        color: ${(props) => props.theme.colors.text};
    }
`;

const SeeVersionLink = styled.a`
    color: ${(props) => props.theme.colors.textBrand};
    cursor: pointer;
    text-decoration: none;

    &:hover {
        text-decoration: underline;
    }
`;

// ============================================================================
// Actor Display Component with Optional Sparkle Icon
// ============================================================================

interface ActorDisplayProps {
    actorName: string;
    actor: any;
}

/**
 * Renders an actor's name with a Sparkle icon if it's the DataHub AI system actor.
 * Makes the name clickable (except for system actors).
 */
const ActorDisplay: React.FC<ActorDisplayProps> = ({ actorName, actor }) => {
    const entityRegistry = useEntityRegistry();
    const isSystem = isSystemActor(actor);

    // System actors shouldn't be clickable
    if (isSystem) {
        return (
            <ActorName>
                <Icon icon={Sparkle} color="iconBrand" size="sm" />
                {actorName}
            </ActorName>
        );
    }

    // Regular actors should be clickable links to their profile
    if (actor) {
        const actorUrl = entityRegistry.getEntityUrl(actor.type, actor.urn);
        return <ClickableText to={actorUrl}>{actorName}</ClickableText>;
    }

    // Fallback for no actor
    return <ActorName>{actorName}</ActorName>;
};

// ============================================================================
// Individual Change Message Components
// ============================================================================

interface ActorOnlyProps {
    actorName: string;
    actor: any;
}

interface ActorWithDetailsProps {
    actorName: string;
    actor: any;
    details: Record<string, string>;
}

const CreatedMessage: React.FC<ActorOnlyProps> = ({ actorName, actor }) => {
    const { t } = useTranslation('entity.types');
    return (
        <ActionText>
            <Trans
                t={t}
                i18nKey="document.changeCreated"
                components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
            />
        </ActionText>
    );
};

const TitleChangedMessage: React.FC<ActorWithDetailsProps> = ({ actorName, actor, details }) => {
    const { t } = useTranslation('entity.types');
    return (
        <ActionText>
            <Trans
                t={t}
                i18nKey="document.changeTitleChanged"
                values={{ title: details.newTitle || t('document.untitledFallback') }}
                components={{ actor: <ActorDisplay actorName={actorName} actor={actor} />, bold: <ActorName /> }}
            />
        </ActionText>
    );
};

interface TextChangedMessageProps {
    actorName: string;
    actor: any;
    onSeeVersion: () => void;
}

const TextChangedMessage: React.FC<TextChangedMessageProps> = ({ actorName, actor, onSeeVersion }) => {
    const { t } = useTranslation('entity.types');
    return (
        <ActionText>
            <Trans
                t={t}
                i18nKey="document.changeTextEdited"
                components={{
                    actor: <ActorDisplay actorName={actorName} actor={actor} />,
                    anchor: <SeeVersionLink onClick={onSeeVersion} />,
                }}
            />
        </ActionText>
    );
};

const StateChangedMessage: React.FC<ActorWithDetailsProps> = ({ actorName, actor, details }) => {
    const { t } = useTranslation('entity.types');
    const { newState } = details;

    if (newState === 'PUBLISHED') {
        return (
            <ActionText>
                <Trans
                    t={t}
                    i18nKey="document.changePublished"
                    components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
                />
            </ActionText>
        );
    }

    if (newState === 'UNPUBLISHED') {
        return (
            <ActionText>
                <Trans
                    t={t}
                    i18nKey="document.changeUnpublished"
                    components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
                />
            </ActionText>
        );
    }

    return (
        <ActionText>
            <Trans
                t={t}
                i18nKey="document.changeStateChanged"
                values={{ state: newState }}
                components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
            />
        </ActionText>
    );
};

const ParentChangedMessage: React.FC<ActorWithDetailsProps> = ({ actorName, actor, details }) => {
    const { t } = useTranslation('entity.types');
    const entityRegistry = useEntityRegistry();
    const { oldParent, newParent } = details;

    // Fetch titles for both old and new parents if they exist
    const { title: oldParentTitle } = useParentDocumentTitle(oldParent);
    const { title: newParentTitle } = useParentDocumentTitle(newParent);

    // Case 1: Moved from one parent to another
    if (oldParent && newParent) {
        const oldParentUrl = entityRegistry.getEntityUrl(EntityType.Document, oldParent);
        const newParentUrl = entityRegistry.getEntityUrl(EntityType.Document, newParent);
        return (
            <ActionText>
                <Trans
                    t={t}
                    i18nKey="document.changeMovedFromTo"
                    values={{ from: oldParentTitle, to: newParentTitle }}
                    components={{
                        actor: <ActorDisplay actorName={actorName} actor={actor} />,
                        fromLink: <ClickableText to={oldParentUrl} />,
                        toLink: <ClickableText to={newParentUrl} />,
                    }}
                />
            </ActionText>
        );
    }

    // Case 2: Moved from root to a parent (or just moved to a parent)
    if (newParent) {
        const newParentUrl = entityRegistry.getEntityUrl(EntityType.Document, newParent);
        return (
            <ActionText>
                <Trans
                    t={t}
                    i18nKey="document.changeMovedTo"
                    values={{ to: newParentTitle }}
                    components={{
                        actor: <ActorDisplay actorName={actorName} actor={actor} />,
                        toLink: <ClickableText to={newParentUrl} />,
                    }}
                />
            </ActionText>
        );
    }

    // Case 3: Moved to root level (or parent was removed)
    if (oldParent) {
        const oldParentUrl = entityRegistry.getEntityUrl(EntityType.Document, oldParent);
        return (
            <ActionText>
                <Trans
                    t={t}
                    i18nKey="document.changeMovedFromToRoot"
                    values={{ from: oldParentTitle }}
                    components={{
                        actor: <ActorDisplay actorName={actorName} actor={actor} />,
                        fromLink: <ClickableText to={oldParentUrl} />,
                    }}
                />
            </ActionText>
        );
    }

    // Fallback: Moved to root level (no old parent specified)
    return (
        <ActionText>
            <Trans
                t={t}
                i18nKey="document.changeMovedToRoot"
                components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
            />
        </ActionText>
    );
};

const DeletedMessage: React.FC<ActorOnlyProps> = ({ actorName, actor }) => {
    const { t } = useTranslation('entity.types');
    return (
        <ActionText>
            <Trans
                t={t}
                i18nKey="document.changeDeleted"
                components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
            />
        </ActionText>
    );
};

const RelatedAssetChangedMessage: React.FC<ActorWithDetailsProps> = ({ actorName, actor, details }) => {
    const { t } = useTranslation('entity.types');
    const entityRegistry = useEntityRegistry();
    const { entityUrn, operation } = details;
    const { entities, loading } = useGetEntities(entityUrn ? [entityUrn] : []);
    const entity = entities[0];

    const action = operation === 'ADD' ? t('document.addedRelatedAsset') : t('document.removedRelatedAsset');

    // While loading, show action without the entity name
    if (loading && entityUrn) {
        return (
            <ActionText>
                <Trans
                    t={t}
                    i18nKey="document.changeRelatedAction"
                    values={{ action }}
                    components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
                />
            </ActionText>
        );
    }

    // If we found an entity, show clickable display name
    if (entity && entityUrn) {
        const displayName = entityRegistry.getDisplayName(entity.type, entity);
        const entityUrl = entityRegistry.getEntityUrl(entity.type, entity.urn);
        return (
            <ActionText>
                <Trans
                    t={t}
                    i18nKey="document.changeRelatedActionEntity"
                    values={{ action, name: displayName }}
                    components={{
                        actor: <ActorDisplay actorName={actorName} actor={actor} />,
                        entity: <ClickableText to={entityUrl} />,
                    }}
                />
            </ActionText>
        );
    }

    return (
        <ActionText>
            <Trans
                t={t}
                i18nKey="document.changeRelatedAction"
                values={{ action }}
                components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
            />
        </ActionText>
    );
};

const RelatedDocumentChangedMessage: React.FC<ActorWithDetailsProps> = ({ actorName, actor, details }) => {
    const { t } = useTranslation('entity.types');
    const entityRegistry = useEntityRegistry();
    const { entityUrn, operation } = details;
    const { entities, loading } = useGetEntities(entityUrn ? [entityUrn] : []);
    const entity = entities[0];

    const action = operation === 'ADD' ? t('document.addedRelatedDocument') : t('document.removedRelatedDocument');

    // While loading, show action without the entity name
    if (loading && entityUrn) {
        return (
            <ActionText>
                <Trans
                    t={t}
                    i18nKey="document.changeRelatedAction"
                    values={{ action }}
                    components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
                />
            </ActionText>
        );
    }

    // If we found an entity, show clickable display name
    if (entity && entityUrn) {
        const displayName = entityRegistry.getDisplayName(entity.type, entity);
        const entityUrl = entityRegistry.getEntityUrl(entity.type, entity.urn);
        return (
            <ActionText>
                <Trans
                    t={t}
                    i18nKey="document.changeRelatedActionEntity"
                    values={{ action, name: displayName }}
                    components={{
                        actor: <ActorDisplay actorName={actorName} actor={actor} />,
                        entity: <ClickableText to={entityUrl} />,
                    }}
                />
            </ActionText>
        );
    }

    return (
        <ActionText>
            <Trans
                t={t}
                i18nKey="document.changeRelatedAction"
                values={{ action }}
                components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
            />
        </ActionText>
    );
};

interface DefaultMessageProps {
    actorName: string;
    actor: any;
    description: string;
}

const DefaultMessage: React.FC<DefaultMessageProps> = ({ actorName, actor, description }) => {
    const { t } = useTranslation('entity.types');
    return (
        <ActionText>
            <Trans
                t={t}
                i18nKey="document.changeDefault"
                values={{ description }}
                components={{ actor: <ActorDisplay actorName={actorName} actor={actor} /> }}
            />
        </ActionText>
    );
};

// ============================================================================
// Main Router Component
// ============================================================================

interface ChangeMessageProps {
    changeType: DocumentChangeType;
    actorName: string;
    actor: any;
    details: Record<string, string>;
    description: string;
    onSeeVersion: () => void;
}

/**
 * Routes to the appropriate change message component based on the change type.
 *
 * To add a new change type:
 * 1. Create a new component above (e.g., `MyNewChangeMessage`)
 * 2. Add a case for it in the switch statement below
 * 3. Pass the necessary props to your component
 */
export const ChangeMessage: React.FC<ChangeMessageProps> = ({
    changeType,
    actorName,
    actor,
    details,
    description,
    onSeeVersion,
}) => {
    switch (changeType) {
        case DocumentChangeType.Created:
            return <CreatedMessage actorName={actorName} actor={actor} />;

        case DocumentChangeType.TitleChanged:
            return <TitleChangedMessage actorName={actorName} actor={actor} details={details} />;

        case DocumentChangeType.TextChanged:
            return <TextChangedMessage actorName={actorName} actor={actor} onSeeVersion={onSeeVersion} />;

        case DocumentChangeType.StateChanged:
            return <StateChangedMessage actorName={actorName} actor={actor} details={details} />;

        case DocumentChangeType.ParentChanged:
            return <ParentChangedMessage actorName={actorName} actor={actor} details={details} />;

        case DocumentChangeType.Deleted:
            return <DeletedMessage actorName={actorName} actor={actor} />;

        case DocumentChangeType.RelatedAssetsChanged:
            return <RelatedAssetChangedMessage actorName={actorName} actor={actor} details={details} />;

        case DocumentChangeType.RelatedDocumentsChanged:
            return <RelatedDocumentChangedMessage actorName={actorName} actor={actor} details={details} />;

        default:
            return <DefaultMessage actorName={actorName} actor={actor} description={description} />;
    }
};
