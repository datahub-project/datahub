import { Pill } from '@components';
import { X } from '@phosphor-icons/react/dist/csr/X';
import React, { useState } from 'react';
import { useHistory } from 'react-router-dom';

import type { SizeOptions } from '@components/theme/config';

import { IconStyleType } from '@app/entityV2/Entity';
import EntityRegistry from '@app/entityV2/EntityRegistry';
import { HoverEntityTooltip } from '@app/recommendations/renderer/component/HoverEntityTooltip';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Entity, EntityType } from '@types';

type EntityPillIconProps = {
    platformLogoUrl?: string | null;
    entityType: EntityType;
    entityRegistry: EntityRegistry;
};

// Renders a platform logo when available, falling back to the entity-type icon
// (either because there is no logo URL or because loading the logo failed).
function EntityPillIcon({ platformLogoUrl, entityType, entityRegistry }: EntityPillIconProps) {
    const [imgError, setImgError] = useState(false);
    if (platformLogoUrl && !imgError) {
        return (
            <img
                src={platformLogoUrl}
                alt=""
                style={{ height: 12, width: 'auto', objectFit: 'contain' }}
                onError={() => setImgError(true)}
            />
        );
    }
    return <>{entityRegistry.getIcon(entityType, 12, IconStyleType.ACCENT)}</>;
}

type Props = {
    entity: Entity;
    size?: SizeOptions;
    /** Shows a remove (X) icon that calls this. */
    onRemove?: () => void;
    dataTestId?: string;
};

/**
 * A document's link to another entity: its icon (or platform logo) and name, with the entity hover card. Opens the
 * entity on click.
 */
export default function RelatedEntityPill({ entity, size = 'md', onRemove, dataTestId }: Props) {
    const entityRegistry = useEntityRegistry();
    const history = useHistory();
    const entityType = entity.type as EntityType;
    const genericProps = entityRegistry.getGenericEntityProperties(entityType, entity);
    const platformLogoUrl = genericProps?.platform?.properties?.logoUrl;
    const url = entityRegistry.getEntityUrl(entityType, entity.urn);

    // The standard entity hover card, as on entity links elsewhere in the app.
    return (
        <HoverEntityTooltip entity={entity} showArrow={false}>
            <span>
                <Pill
                    label={entityRegistry.getDisplayName(entityType, entity)}
                    variant="filled"
                    color="gray"
                    size={size}
                    clickable
                    onPillClick={() => history.push(url)}
                    customIconRenderer={() => (
                        <EntityPillIcon
                            platformLogoUrl={platformLogoUrl}
                            entityType={entityType}
                            entityRegistry={entityRegistry}
                        />
                    )}
                    rightIcon={onRemove ? X : undefined}
                    onClickRightIcon={
                        onRemove
                            ? (e) => {
                                  e.stopPropagation();
                                  onRemove();
                              }
                            : undefined
                    }
                    dataTestId={dataTestId}
                />
            </span>
        </HoverEntityTooltip>
    );
}
