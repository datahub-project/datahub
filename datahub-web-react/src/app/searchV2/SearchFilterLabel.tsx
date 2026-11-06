import { Avatar, Tooltip } from '@components';
import * as React from 'react';

import { AvatarType } from '@components/components/AvatarStack/types';

import GlossaryTermPill from '@app/glossaryV2/GlossaryTermPill';
import { getGlossaryTermColor, useGenerateGlossaryColorFromPalette } from '@app/glossaryV2/colorUtils';
import useGetBrowseV2LabelOverride from '@app/searchV2/filters/useGetBrowseV2LabelOverride';
import { BROWSE_PATH_V2_FILTER_NAME, ENTITY_FILTER_NAME, MAX_COUNT_VAL } from '@app/searchV2/utils/constants';
import { formatNumber } from '@app/sharedV2/formatNumber';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { DataProductLink } from '@app/sharedV2/tags/DataProductLink';
import { DomainLink } from '@app/sharedV2/tags/DomainLink';
import TagPill from '@app/sharedV2/tags/TagPill';
import { capitalizeFirstLetterOnly } from '@app/sharedV2/textUtil';
import { useEntityRegistry } from '@app/useEntityRegistry';

import {
    Container,
    CorpGroup,
    CorpUser,
    DataPlatform,
    DataPlatformInstance,
    DataProduct,
    Domain,
    Entity,
    EntityType,
    GlossaryTerm,
    Tag as TagType,
} from '@types';

type Props = {
    field: string;
    value: string;
    count?: number;
    entity?: Entity | null; // TODO: If the entity is not provided, we should hydrate it.
    hideCount?: boolean;
};

// The logo sits inline before the label text, so it renders without the shared icon's tile padding.
const INLINE_PLATFORM_ICON_STYLES = {
    display: 'inline-flex',
    verticalAlign: 'middle',
    padding: 0,
    marginRight: 4,
};

// SearchFilterLabel renders custom labels for entity, tag, term & data platform filters. All other filters use the default behavior.
export const SearchFilterLabel = ({ field, value, entity, count, hideCount }: Props) => {
    const entityRegistry = useEntityRegistry();
    const filterLabelOverride = useGetBrowseV2LabelOverride(field, value, entityRegistry);
    const generateGlossaryColor = useGenerateGlossaryColorFromPalette();
    const countText = hideCount ? '' : ` (${count === MAX_COUNT_VAL ? '10k+' : formatNumber(count)})`;

    if (field === ENTITY_FILTER_NAME) {
        const entityType = value.toUpperCase() as EntityType;
        return (
            <span>
                {entityType ? entityRegistry.getCollectionName(entityType) : value}
                {countText}
            </span>
        );
    }

    if (entity?.type === EntityType.Tag) {
        const tag = entity as TagType;
        const displayName = entityRegistry.getDisplayName(EntityType.Tag, tag);
        return (
            <Tooltip title={displayName}>
                <TagPill name={displayName} color={tag?.properties?.colorHex} colorHash={tag?.urn} size="sm" />
                {countText}
            </Tooltip>
        );
    }

    if (entity?.type === EntityType.CorpUser) {
        const user = entity as CorpUser;
        const displayName = entityRegistry.getDisplayName(EntityType.CorpUser, user);
        return (
            <Tooltip title={displayName}>
                <Avatar
                    name={displayName}
                    imageUrl={user.editableProperties?.pictureLink || undefined}
                    type={AvatarType.user}
                    size="sm"
                />
                {displayName}
                {countText}
            </Tooltip>
        );
    }

    if (entity?.type === EntityType.CorpGroup) {
        const group = entity as CorpGroup;
        const displayName = entityRegistry.getDisplayName(EntityType.CorpGroup, group);
        const truncatedDisplayName = displayName.length > 25 ? `${displayName.slice(0, 25)}...` : displayName;
        return (
            <Tooltip title={displayName}>
                <Avatar name={displayName} type={AvatarType.group} size="sm" />
                {truncatedDisplayName}
                {countText}
            </Tooltip>
        );
    }

    if (entity?.type === EntityType.GlossaryTerm) {
        const term = entity as GlossaryTerm;
        const displayName = entityRegistry.getDisplayName(EntityType.GlossaryTerm, term);
        const termColor = getGlossaryTermColor(term, generateGlossaryColor);
        return (
            <Tooltip title={displayName}>
                <GlossaryTermPill name={displayName} color={termColor} size="sm" />
                {countText}
            </Tooltip>
        );
    }

    if (entity?.type === EntityType.DataPlatform) {
        const platform = entity as DataPlatform;
        const displayName =
            platform.properties?.displayName ||
            platform.info?.displayName ||
            capitalizeFirstLetterOnly(platform.name) ||
            '';
        const truncatedDisplayName = displayName.length > 25 ? `${displayName.slice(0, 25)}...` : displayName;
        return (
            <Tooltip title={displayName}>
                {!!platform.properties?.logoUrl && (
                    <PlatformIcon
                        platform={platform}
                        size={18}
                        alt={displayName}
                        styles={INLINE_PLATFORM_ICON_STYLES}
                    />
                )}
                <span>
                    {truncatedDisplayName}
                    {countText}
                </span>
            </Tooltip>
        );
    }

    if (entity?.type === EntityType.DataPlatformInstance) {
        const platform = entity as DataPlatformInstance;
        const displayName = platform.instanceId;
        const truncatedDisplayName = displayName.length > 25 ? `${displayName.slice(0, 25)}...` : displayName;
        return (
            <Tooltip title={displayName}>
                {truncatedDisplayName}
                {countText}
            </Tooltip>
        );
    }

    if (entity?.type === EntityType.Container) {
        const container = entity as Container;
        const displayName = entityRegistry.getDisplayName(EntityType.Container, container);
        const truncatedDisplayName = displayName.length > 25 ? `${displayName.slice(0, 25)}...` : displayName;
        return (
            <Tooltip title={displayName}>
                {!!container.platform?.properties?.logoUrl && (
                    <PlatformIcon
                        platform={container.platform}
                        size={18}
                        alt={container.properties?.name}
                        styles={INLINE_PLATFORM_ICON_STYLES}
                    />
                )}
                <span>
                    {truncatedDisplayName}
                    {countText}
                </span>
            </Tooltip>
        );
    }

    if (entity?.type === EntityType.Domain) {
        const domain = entity as Domain;
        const displayName = entityRegistry.getDisplayName(EntityType.Domain, domain);
        const truncatedDomainName = displayName.length > 25 ? `${displayName.slice(0, 25)}...` : displayName;
        return (
            <Tooltip title={displayName}>
                <DomainLink domain={domain} name={truncatedDomainName} tagStyle={{ fontSize: 10 }} fontSize={10} />
                {countText}
            </Tooltip>
        );
    }

    if (entity?.type === EntityType.DataProduct) {
        const displayName = entityRegistry.getDisplayName(EntityType.DataProduct, entity);
        const truncatedName = displayName.length > 25 ? `${displayName.slice(0, 25)}...` : displayName;
        return (
            <Tooltip title={displayName}>
                <DataProductLink dataProduct={entity as DataProduct} name={truncatedName} readOnly />
                {countText}
            </Tooltip>
        );
    }

    // Warning: Special casing for Sub-Types
    if (field === 'typeNames') {
        const displayName = capitalizeFirstLetterOnly(value) || '';
        const truncatedDomainName = displayName.length > 25 ? `${displayName.slice(0, 25)}...` : displayName;
        return (
            <Tooltip title={displayName}>
                <span>
                    {truncatedDomainName}
                    {countText}
                </span>
            </Tooltip>
        );
    }

    if (field === 'degree') {
        return <>{value}</>;
    }

    if (field === BROWSE_PATH_V2_FILTER_NAME) {
        return <>{filterLabelOverride || value}</>;
    }

    return (
        <>
            {value}
            {countText}
        </>
    );
};
