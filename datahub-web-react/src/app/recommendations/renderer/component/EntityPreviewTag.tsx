import { Divider, Pill, Tooltip } from '@components';
import { Maybe } from 'graphql/jsutils/Maybe';
import React from 'react';
import { Link } from 'react-router-dom';
import styled from 'styled-components';

import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import { useEmbeddedProfileLinkProps } from '@src/app/sharedV2/useEmbeddedProfileLinkProps';

const PLATFORM_LOGO_SIZE = 16;
const PLATFORM_LOGO_STYLES = { padding: 0, background: 'transparent' };

const EntityPill = styled(Pill)<{ $showMargin?: boolean }>`
    margin: ${(props) => (props.$showMargin ? '4px' : '0px')};
    max-width: inherit;
`;

const IconContainer = styled.span`
    display: flex;
    align-items: center;
    gap: 2px;
`;

const DisplayNameContainer = styled.span`
    overflow: hidden;
    display: flex;
    align-items: center;
    span {
        overflow: hidden;
        text-overflow: ellipsis;
    }
`;

const ColumnName = styled.span`
    color: ${(props) => props.theme.colors.textSecondary};
    font-family: 'Roboto Mono', monospace;
    font-weight: bold;
`;

const ColumnDivider = styled(Divider)`
    margin: 0 4px;
`;

const StyledLink = styled(Link)`
    max-width: inherit;
`;

type Props = {
    displayName: string;
    url: string;
    platformLogoUrl?: string;
    platformLogoUrls?: Maybe<string>[];
    logoComponent?: React.ReactNode;
    onClick?: () => void;
    columnName?: string;
    dataTestId?: string;
    showNameTooltip?: boolean;
    showMargin?: boolean;
};

const constructExternalUrl = (url) => {
    if (!url) return null;

    const [baseUrl, queryString] = url.split('?');
    const newBaseUrl = `${baseUrl}/`;

    return queryString ? `${newBaseUrl}?${queryString}` : newBaseUrl;
};

export const EntityPreviewTag = ({
    displayName,
    url,
    platformLogoUrl,
    platformLogoUrls,
    logoComponent,
    onClick,
    columnName,
    dataTestId,
    showNameTooltip = true,
    showMargin = true,
}: Props) => {
    const externalUrl = constructExternalUrl(url);
    const linkProps = useEmbeddedProfileLinkProps();

    const logoUrls = platformLogoUrls?.slice(0, 2);
    let logos: React.ReactNode = logoComponent;
    if (platformLogoUrl && !platformLogoUrls) {
        logos = (
            <PlatformIcon
                platform={null}
                customLogoUrl={platformLogoUrl}
                size={PLATFORM_LOGO_SIZE}
                alt=""
                styles={PLATFORM_LOGO_STYLES}
            />
        );
    } else if (logoUrls) {
        logos = logoUrls.map((logoUrl, index) => (
            <PlatformIcon
                // eslint-disable-next-line react/no-array-index-key
                key={`${logoUrl}-${index}`}
                platform={null}
                customLogoUrl={logoUrl || ''}
                size={PLATFORM_LOGO_SIZE}
                alt=""
                styles={PLATFORM_LOGO_STYLES}
            />
        ));
    }

    return (
        <StyledLink to={externalUrl} {...linkProps} onClick={onClick} data-testid={dataTestId}>
            <EntityPill
                $showMargin={showMargin}
                label={displayName}
                variant="outline"
                color="gray"
                size="sm"
                clickable
                dataTestId={dataTestId ? `${dataTestId}-pill` : undefined}
                customIconRenderer={logos ? () => <IconContainer>{logos}</IconContainer> : undefined}
                labelNode={
                    <DisplayNameContainer>
                        <Tooltip title={displayName} showArrow={false} open={showNameTooltip ? undefined : false}>
                            <span className="test-mini-preview-class">{displayName}</span>
                        </Tooltip>
                        {columnName && (
                            <Tooltip title={columnName} showArrow={false} open={showNameTooltip ? undefined : false}>
                                <ColumnDivider type="vertical" />
                                <ColumnName>{columnName}</ColumnName>
                            </Tooltip>
                        )}
                    </DisplayNameContainer>
                }
            />
        </StyledLink>
    );
};
