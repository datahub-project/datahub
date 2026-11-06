import { Text } from '@components';
import { Maybe } from 'graphql/jsutils/Maybe';
import React from 'react';
import styled from 'styled-components';

import ContainerLink from '@app/entityV2/shared/containers/profile/header/PlatformContent/ContainerLink';
import {
    Ellipsis,
    ParentNodesWrapper as ParentContainersWrapper,
    StyledTooltip,
} from '@app/entityV2/shared/containers/profile/header/PlatformContent/ParentNodesView';
import ParentEntities from '@app/search/filters/ParentEntities';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { useIsShowSeparateSiblingsEnabled } from '@src/app/useAppConfig';

import { Container, Entity } from '@types';

const LogoIcon = styled.span`
    display: flex;
    gap: 4px;
    margin-right: 4px;
`;

const PLATFORM_LOGO_SIZE = 17;
const PLATFORM_LOGO_STYLES = { padding: 0, background: 'transparent' };

const PlatformContentWrapper = styled.div`
    display: flex;
    align-items: center;
    margin: 0px 8px 0px 0;
    flex-wrap: nowrap;
    flex: 1;
`;

const PlatformText = styled(Text).attrs({ type: 'span', size: 'xs', weight: 'normal', color: 'textSecondary' })`
    line-height: inherit;
    text-transform: capitalize;
    white-space: nowrap;
`;

const PlatformDivider = styled.div`
    display: inline-block;
    margin: 0 10px;
    border-left: 1px solid ${(props) => props.theme.colors.border};
    height: 16px;
    vertical-align: text-top;
`;

export function getParentContainerNames(containers?: Maybe<Container>[] | null) {
    let parentNames = '';
    if (containers) {
        [...containers].reverse().forEach((container, index) => {
            if (container?.properties) {
                if (index !== 0) {
                    parentNames += ' > ';
                }
                parentNames += container.properties.name;
            }
        });
    }
    return parentNames;
}

interface Props {
    platformName?: string;
    platformLogoUrl?: Maybe<string>;
    platformNames?: Maybe<string>[];
    platformLogoUrls?: Maybe<string>[];
    entityLogoComponent?: JSX.Element;
    instanceId?: string;
    typeIcon?: JSX.Element;
    entityType?: string;
    parentContainers?: Maybe<Container>[] | null;
    parentEntities?: Entity[] | null;
    parentContainersRef: React.RefObject<HTMLDivElement>;
    areContainersTruncated: boolean;
}

function PlatformContentView(props: Props) {
    const {
        parentEntities,
        platformName,
        platformLogoUrl,
        platformNames,
        platformLogoUrls,
        entityLogoComponent,
        instanceId,
        typeIcon,
        entityType,
        parentContainers,
        parentContainersRef,
        areContainersTruncated,
    } = props;

    const directParentContainer = parentContainers && parentContainers[0];
    const remainingParentContainers = parentContainers && parentContainers.slice(1, parentContainers.length);

    const shouldShowSeparateSiblings = useIsShowSeparateSiblingsEnabled();
    const showSiblingPlatformLogos = !shouldShowSeparateSiblings && !!platformLogoUrls;
    const showSiblingPlatformNames = !shouldShowSeparateSiblings && !!platformNames;

    return (
        <PlatformContentWrapper>
            {platformName && (
                <>
                    <LogoIcon>
                        {!platformLogoUrl && !platformLogoUrls && entityLogoComponent}
                        {!!platformLogoUrl && !showSiblingPlatformLogos && (
                            <PlatformIcon
                                platform={null}
                                customLogoUrl={platformLogoUrl}
                                alt={platformName}
                                size={PLATFORM_LOGO_SIZE}
                                styles={PLATFORM_LOGO_STYLES}
                            />
                        )}
                        {!!showSiblingPlatformLogos &&
                            platformLogoUrls
                                .slice(0, 2)
                                .map((platformLogoUrlsEntry) => (
                                    <PlatformIcon
                                        key={platformLogoUrlsEntry}
                                        platform={null}
                                        customLogoUrl={platformLogoUrlsEntry || undefined}
                                        alt={platformName}
                                        size={PLATFORM_LOGO_SIZE}
                                        styles={PLATFORM_LOGO_STYLES}
                                    />
                                ))}
                    </LogoIcon>
                    <PlatformText>
                        {/* eslint-disable-next-line i18next/no-literal-string -- separator joining platform names, not standalone UI text */}
                        <span>{showSiblingPlatformNames ? platformNames.join(' & ') : platformName}</span>
                    </PlatformText>
                    <PlatformDivider data-testid="platform-divider" />
                </>
            )}
            {instanceId && (
                <PlatformText>
                    {instanceId}
                    <PlatformDivider data-testid="divider" />
                </PlatformText>
            )}
            {typeIcon && <LogoIcon>{typeIcon}</LogoIcon>}
            <PlatformText>{entityType}</PlatformText>
            {(!!parentContainers?.length || !!parentEntities?.length) && <PlatformDivider data-testid="divider" />}
            <StyledTooltip
                title={getParentContainerNames(parentContainers)}
                overlayStyle={areContainersTruncated ? {} : { display: 'none' }}
            >
                {/* eslint-disable-next-line i18next/no-literal-string -- visual truncation indicator, not translatable UI text */}
                {areContainersTruncated && <Ellipsis>...</Ellipsis>}
                <ParentContainersWrapper ref={parentContainersRef}>
                    {remainingParentContainers &&
                        remainingParentContainers.map((container) => (
                            <span key={container?.urn}>
                                <ContainerLink container={container} />
                                <PlatformDivider data-testid="divider" />
                            </span>
                        ))}
                </ParentContainersWrapper>
                {directParentContainer && <ContainerLink container={directParentContainer} />}
            </StyledTooltip>
            <ParentEntities parentEntities={parentEntities || []} numVisible={3} />
        </PlatformContentWrapper>
    );
}

export default PlatformContentView;
