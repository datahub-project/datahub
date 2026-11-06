import { BookmarkSimple } from '@phosphor-icons/react/dist/csr/BookmarkSimple';
import { BookmarksSimple } from '@phosphor-icons/react/dist/csr/BookmarksSimple';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import LifecycleStageBadge from '@app/entityV2/shared/containers/profile/header/LifecycleStageBadge';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { VersionPill } from '@app/entityV2/shared/versioning/common';
import GlossaryColoredIcon from '@app/glossaryV2/GlossaryColoredIcon';
import { resolveGlossaryEntityColor, useGenerateGlossaryColorFromPalette } from '@app/glossaryV2/colorUtils';
import { getGlossaryEntityIcon } from '@app/glossaryV2/utils';
import { Pill, Tooltip } from '@src/alchemy-components';

import { DisplayProperties, EntityType, Maybe } from '@types';

const SmallDescription = styled.div`
    color: ${(props) => props.theme.colors.textSecondary};
    overflow: hidden;
`;

const StyledIcon = styled(GlossaryColoredIcon)`
    margin-right: 12px;
`;

const EntityDetailsWrapper = styled.div`
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 16px 16px;
    border: 1px solid ${(props) => props.theme.colors.border};
    border-radius: 16px;
    position: relative;
    overflow: hidden;

    &:hover {
        transition: 0.15s;
        background-color: ${(props) => props.theme.colors.bgHover};
    }
`;

const EntityName = styled.div`
    color: ${(props) => props.theme.colors.text};
    font-size: 14px;
    font-weight: bold;
`;

const EntityTitleWrapper = styled.div`
    display: flex;
    align-items: center;
`;

const NameAndDescription = styled.div`
    display: flex;
    flex-direction: column;
    overflow: hidden;
`;

const Icons = styled.div`
    display: flex;
    flex-direction: row;
    align-items: center;
    gap: 5px;
`;

const MAX_DESCRIPTION_LENGTH = 100;
const MAX_DEPTH_QUERIED = 4;
const TRUNCATION_SUFFIX = '...';

interface Props {
    name: string;
    description: string | undefined;
    type: EntityType;
    urn: string;
    entityData: GenericEntityProperties | null;
    displayProperties?: Maybe<DisplayProperties>;
    nodeCount?: Maybe<number>;
    termCount?: Maybe<number>;
    maxDepth?: number;
    versionProperties?: { version?: { versionTag?: string | null } | null; isLatest?: boolean | null } | null;
    termStatus?: {
        lifecycleStage?: { urn: string; name: string; description?: string | null } | null;
    } | null;
}

const GlossaryListCard = (props: Props) => {
    const { t } = useTranslation('governance.glossary');
    const {
        name,
        description,
        type,
        entityData,
        urn,
        displayProperties,
        nodeCount,
        termCount,
        maxDepth,
        versionProperties,
        termStatus,
    } = props;
    const versionTag = versionProperties?.version?.versionTag;
    const isDescriptionTruncated = description && description.length > MAX_DESCRIPTION_LENGTH;
    const truncatedDescription = description?.slice(0, MAX_DESCRIPTION_LENGTH);
    const isExceedingMaxDepth = (maxDepth || 0) > MAX_DEPTH_QUERIED;
    const generateColor = useGenerateGlossaryColorFromPalette();
    const isNode = type === EntityType.GlossaryNode;
    // Route through the canonical resolver so children render the same color here, in the
    // sidebar, and in the header. The currently-viewed entity is the immediate parent for
    // this card — pass its resolved color as `inheritedColor` so children without their own
    // explicit color inherit the parent's identity rather than landing on a palette slot
    // derived from their own URN.
    const inheritedColor = entityData
        ? entityData.displayProperties?.colorHex || generateColor(entityData.urn ?? urn)
        : undefined;
    const glossaryColor = resolveGlossaryEntityColor(
        { urn, displayProperties: displayProperties ?? null },
        generateColor,
        { inheritedColor },
    );
    const Icon = getGlossaryEntityIcon(type);

    return (
        <EntityDetailsWrapper>
            <EntityTitleWrapper>
                <StyledIcon color={glossaryColor} icon={Icon} size={40} iconSize={16} weight="regular" />
                <NameAndDescription>
                    <EntityName>{name}</EntityName>
                    {!!versionTag && (
                        <VersionPill size="xs" label={versionTag} isLatest={versionProperties?.isLatest ?? false} />
                    )}
                    <LifecycleStageBadge lifecycleStage={termStatus?.lifecycleStage} />
                    {description && (
                        <SmallDescription>
                            {truncatedDescription}
                            {isDescriptionTruncated ? TRUNCATION_SUFFIX : null}
                        </SmallDescription>
                    )}
                </NameAndDescription>
            </EntityTitleWrapper>
            {isNode ? (
                <Icons>
                    <Tooltip
                        title={t('card.nodeGroupCountTooltip', { count: nodeCount || 0 })}
                        placement="top"
                        showArrow={false}
                    >
                        <Pill
                            label={`${nodeCount ?? 0}${isExceedingMaxDepth ? `+` : ''}`}
                            leftIcon={BookmarksSimple}
                            size="sm"
                            color="gray"
                        />
                    </Tooltip>
                    <Tooltip
                        title={t('card.termCountTooltip', { count: termCount || 0 })}
                        placement="top"
                        showArrow={false}
                    >
                        <Pill
                            label={`${termCount ?? 0}${isExceedingMaxDepth ? `+` : ''}`}
                            leftIcon={BookmarkSimple}
                            size="sm"
                            color="gray"
                        />
                    </Tooltip>
                </Icons>
            ) : null}
        </EntityDetailsWrapper>
    );
};

export default GlossaryListCard;
