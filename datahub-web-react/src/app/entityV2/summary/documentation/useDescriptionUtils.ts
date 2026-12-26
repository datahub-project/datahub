import i18next from 'i18next';
import { useEffect, useState } from 'react';

import analytics, { EntityActionType, EventType } from '@app/analytics';
import { useEntityData, useEntityUpdate, useMutationUrn, useRefetch } from '@app/entityV2/shared/EntityContext';
import { getAssetDescriptionDetails } from '@app/entityV2/shared/tabs/Documentation/utils';
import { GenericEntityUpdate } from '@app/entityV2/shared/types';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { sanitizeRichText } from '@src/alchemy-components/components/Editor/utils';

import { useUpdateDescriptionMutation } from '@graphql/mutations.generated';

/** A read-only description from another source, shown only while the entity has no DataHub description. */
export type FallbackDescription = {
    text: string;
    sourceLabel: string;
};

/** The DataHub description the About section shows for the current entity. */
export function useDisplayedDescription(): string {
    const { entityData } = useEntityData();
    return getAssetDescriptionDetails({ entityProperties: entityData }).displayedDescription;
}

/** The fallback About shows: only when there is no DataHub description (which always wins) and it has text. */
export function getShownFallbackDescription(
    displayedDescription: string,
    fallback?: FallbackDescription,
): FallbackDescription | undefined {
    const text = fallback?.text.trim();
    if (displayedDescription || !fallback || !text) return undefined;
    return { ...fallback, text };
}

export function useDescriptionUtils() {
    const { entityType, urn } = useEntityData();
    const entityRegistry = useEntityRegistry();
    const mutationUrn = useMutationUrn();
    const refetch = useRefetch();

    const [updateDescriptionMutation] = useUpdateDescriptionMutation();

    const displayedDescription = useDisplayedDescription();

    const [updatedDescription, setUpdatedDescription] = useState<string>(displayedDescription);
    const updateEntity = useEntityUpdate<GenericEntityUpdate>();

    useEffect(() => {
        setUpdatedDescription(displayedDescription);
    }, [displayedDescription]);

    const updateDescriptionLegacy = () => {
        return updateEntity?.({
            variables: { urn: mutationUrn, input: { editableProperties: { description: updatedDescription } } },
        });
    };

    const updateDescription = () => {
        return updateDescriptionMutation({
            variables: {
                input: {
                    description: sanitizeRichText(updatedDescription),
                    resourceUrn: mutationUrn,
                },
            },
        });
    };

    const handleDescriptionUpdate = async () => {
        if (updateEntity) {
            // Use the legacy update description path.
            await updateDescriptionLegacy();
        } else {
            // Use the new update description path.
            await updateDescription();
        }
        refetch();
        analytics.event({
            type: EventType.EntityActionEvent,
            actionType: EntityActionType.UpdateDescription,
            entityType,
            entityUrn: urn,
        });
    };

    const emptyDescriptionText = i18next.t('entity.profile.summary:documentation.writePlaceholder', {
        entityName: entityRegistry.getEntityName(entityType)?.toLowerCase(),
    });

    return {
        displayedDescription,
        updatedDescription,
        setUpdatedDescription,
        handleDescriptionUpdate,
        emptyDescriptionText,
    };
}
