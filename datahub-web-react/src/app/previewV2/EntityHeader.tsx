import React from 'react';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import { DeprecationFormData } from '@app/entityV2/shared/EntityDropdown/useHandleDeprecateDomain';
import { DeprecationIcon } from '@app/entityV2/shared/components/styled/DeprecationIcon';
import LifecycleStageBadge from '@app/entityV2/shared/containers/profile/header/LifecycleStageBadge';
import StructuredPropertyBadge from '@app/entityV2/shared/containers/profile/header/StructuredPropertyBadge';
import { GenericEntityProperties } from '@app/entityV2/shared/types';
import VersioningBadge from '@app/entityV2/shared/versioning/VersioningBadge';
import DegreeBadge from '@app/previewV2/DegreeBadge';
import HealthIcon from '@app/previewV2/HealthIcon';
import SearchTextHighlighter from '@app/searchV2/matches/SearchTextHighlighter';
import { useEmbeddedProfileLinkProps } from '@app/sharedV2/useEmbeddedProfileLinkProps';

import { DataPlatform, Deprecation, Health, Maybe } from '@types';

const EntityTitleContainer = styled.div`
    display: flex;
    align-items: center;
    gap: 0.5rem;
    font-size: 16px;
    min-width: 15em;
`;

const StyledLink = styled(Link)`
    min-width: 0;
`;

const TitleStack = styled.div`
    display: flex;
    flex-direction: column;
    min-width: 0;
`;

const EntityTitle = styled.div<{ $titleSizePx?: number }>`
    &&& {
        font-size: ${(props) => props.$titleSizePx || 16}px;
        font-weight: 500;
        vertical-align: middle;

        :hover {
            color: ${(p) => p.theme.colors.textHover};
        }
    }

    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    font-size: 13px;
    color: ${(p) => p.theme.colors.textBrand};
    height: 100%;
`;

interface EntityHeaderProps {
    name: string;
    /** A second line under the title (e.g. which dataset a column belongs to). */
    subtitle?: React.ReactNode;
    onClick?: () => void;
    titleSizePx?: number;
    url: string;
    urn: string;
    deprecation: Deprecation | null | undefined;
    health: Health[] | undefined;
    degree?: number;
    connectionName?: Maybe<string>;
    previewData?: GenericEntityProperties | null;
    refetchDeprecation?: (formData?: DeprecationFormData) => void;
}

const EntityHeader: React.FC<EntityHeaderProps> = ({
    name,
    subtitle,
    onClick,
    titleSizePx,
    url,
    urn,
    deprecation,
    health,
    degree,
    connectionName,
    previewData,
    refetchDeprecation,
}) => {
    const linkProps = useEmbeddedProfileLinkProps();

    const titleLink = (
        <StyledLink to={`${url}/`} {...linkProps} onClick={() => onClick?.()}>
            <EntityTitle title={name} $titleSizePx={titleSizePx} data-testid="entity-title">
                <SearchTextHighlighter field="name" text={name || urn} />
            </EntityTitle>
        </StyledLink>
    );

    return (
        <EntityTitleContainer>
            {subtitle ? (
                <TitleStack>
                    {titleLink}
                    {subtitle}
                </TitleStack>
            ) : (
                titleLink
            )}
            {degree !== undefined && <DegreeBadge degree={degree} connectionName={connectionName} />}
            {deprecation?.deprecated && (
                <DeprecationIcon
                    urn={urn}
                    deprecation={deprecation}
                    showUndeprecate
                    showText={false}
                    refetch={refetchDeprecation}
                />
            )}
            {health && <HealthIcon urn={urn} health={health} baseUrl={url} />}
            {previewData?.status?.lifecycleStage ? (
                <LifecycleStageBadge lifecycleStage={previewData.status.lifecycleStage} />
            ) : (
                <StructuredPropertyBadge
                    structuredProperties={previewData?.structuredProperties}
                    platformUrn={(previewData?.platform as DataPlatform | undefined)?.urn}
                />
            )}
            <VersioningBadge versionProperties={previewData?.versionProperties ?? undefined} showPopover={false} />
        </EntityTitleContainer>
    );
};

export default EntityHeader;
