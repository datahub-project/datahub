import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { CaretUp } from '@phosphor-icons/react/dist/csr/CaretUp';
import { Placeholder } from '@phosphor-icons/react/dist/csr/Placeholder';
import React, { HTMLAttributes, forwardRef } from 'react';
import styled from 'styled-components';

import { Icon } from '@components/components/Icon';
import { Skeleton } from '@components/components/Skeleton';

import { GenericEntityProperties } from '@app/entityV2/shared/types';
import MultiLineSkeleton from '@app/lineageV3/components/MultiLineSkeleton';
import { LINEAGE_HANDLE_OFFSET } from '@app/lineageV3/lineageLayout';
import { GenericPropertiesContextPath } from '@app/previewV2/ContextPath';
import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';
import OverflowTitle from '@app/sharedV2/text/OverflowTitle';

import { EntityType } from '@types';

const UnexpandedCardWrapper = styled.div`
    border-radius: 12px;

    flex-shrink: 0;
    width: 100%;
    overflow: hidden;

    display: flex;
    flex-direction: column;
    justify-content: space-between;
`;

const SideElementsWrapper = styled.div`
    position: absolute;
    top: ${LINEAGE_HANDLE_OFFSET}px;
    width: 100%;
    left: 0;
    z-index: -2;
`;

const VerticalElementsWrapper = styled.div`
    position: absolute;
    left: 50%;
    top: 0;
    height: 100%;
    z-index: -2;
`;

const CardWrapper = styled.div`
    display: flex;
    gap: 8px;
    padding: 8px;
`;

const PlatformIconsWrapper = styled.div`
    display: flex;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 4px;
    min-width: 20px;
    padding: 4px 0;
`;

const BodyWrapper = styled.div`
    font-size: 14px;

    display: flex;
    flex-direction: column;
    justify-content: center;
    min-width: 0;
    width: 100%;
`;

const TopRowWrapper = styled.div`
    font-size: 12px;

    max-height: 20px;

    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
`;

const MenuActionsWrapper = styled.span`
    font-size: 14px;

    display: flex;
    align-items: center;
    justify-content: end;
    gap: 8px;
`;

const ColumnButtonWrapper = styled.div`
    color: ${(props) => props.theme.colors.text};
    font-weight: 600;
    letter-spacing: -0.06px;
    line-height: 1.5;
    cursor: pointer;

    border-top: 1px solid ${(props) => props.theme.colors.border};
    border-bottom-left-radius: 12px;
    border-bottom-right-radius: 12px;

    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    padding: 0 8px;
    flex: 1 1 35px;
    min-height: 27px;
    max-height: 35px;

    :hover {
        background-color: ${(props) => props.theme.colors.bgSurface};
    }
`;

const PLATFORM_ICON_STYLES = { padding: 0 };

// Defaults to phosphor icon if the img fails to load for any reason. PlatformIcon retries once without
// crossOrigin after its first error (logos served without CORS headers), so only fall back on the second.
const LineagePlatformIcon = ({ src, alt }: { src: string; alt: string }) => {
    const [errored, setErrored] = React.useState(false);
    const errorCount = React.useRef(0);

    if (errored) {
        return <Icon size="lg" icon={Placeholder} />;
    }

    return (
        <PlatformIcon
            platform={null}
            customLogoUrl={src}
            alt={alt}
            size={16}
            styles={PLATFORM_ICON_STYLES}
            onError={() => {
                errorCount.current += 1;
                if (errorCount.current > 1) setErrored(true);
            }}
        />
    );
};

const Title = styled(OverflowTitle)`
    color: ${(props) => props.theme.colors.text};
    font-weight: 500;
`;

const StyledContextPath = styled(GenericPropertiesContextPath)`
    font-weight: 400;
`;

interface Props extends HTMLAttributes<HTMLDivElement> {
    urn: string;
    type: EntityType;
    loading: boolean;

    // For rendering context path only
    properties?: GenericEntityProperties;

    name: string;
    nameExtra?: React.ReactNode;
    nameHighlight?: { text: string; color: string };

    // Rendered when there are no platform icons
    typeIcon?: React.ReactNode;
    platformIcons: string[];
    menuActions?: React.ReactNode[];

    // Section beneath name
    extraDetails?: React.ReactNode;

    // For rendering upstream / downstream elements like handles and expand/collapse buttons
    sideElements?: React.ReactNode;
    verticalElements?: React.ReactNode;

    childrenOpen: boolean;
    toggleChildren?: (e: React.MouseEvent<HTMLDivElement, MouseEvent>) => void;
    childrenText?: React.ReactNode;
}

export default forwardRef<HTMLDivElement, Props>(LineageCard);

function LineageCard(
    {
        urn,
        type,
        loading,
        properties,
        name,
        nameExtra,
        nameHighlight,
        typeIcon,
        platformIcons,
        menuActions,
        extraDetails,
        sideElements,
        verticalElements,
        childrenOpen,
        toggleChildren,
        childrenText,
        ...props
    }: Props,
    ref: React.Ref<HTMLDivElement>,
) {
    return (
        <UnexpandedCardWrapper data-testid={`unexpanded-lineage-card-${urn}`}>
            {loading || !name ? (
                <CardSkeleton extraDetails={extraDetails} />
            ) : (
                <CardWrapper {...props} ref={ref}>
                    <PlatformIconsWrapper>
                        {platformIcons.length === 0 && typeIcon}
                        {platformIcons.map((icon) => (
                            /* eslint-disable-next-line i18next/no-literal-string -- (untranslated-text) internal alt fallback, not user-facing */
                            <LineagePlatformIcon key={icon} src={icon} alt="Platform" />
                        ))}
                    </PlatformIconsWrapper>
                    <BodyWrapper>
                        <TopRowWrapper>
                            {!!properties && <StyledContextPath properties={properties} hideTypeIcons linksDisabled />}
                            <MenuActionsWrapper>
                                {/* eslint-disable-next-line react/no-array-index-key */}
                                {menuActions?.map((action, index) => action && <span key={index}>{action}</span>)}
                            </MenuActionsWrapper>
                        </TopRowWrapper>
                        <Title
                            title={name}
                            highlightText={nameHighlight?.text}
                            highlightColor={nameHighlight?.color}
                            extra={nameExtra}
                        />
                        {extraDetails}
                    </BodyWrapper>
                </CardWrapper>
            )}
            <SideElementsWrapper>{sideElements}</SideElementsWrapper>
            <VerticalElementsWrapper>{verticalElements}</VerticalElementsWrapper>
            {loading
                ? (type === EntityType.Dataset || type === EntityType.Chart) && <ColumnDropdownSkeleton />
                : !!childrenText && (
                      <ColumnButtonWrapper data-testid="expand-contract-columns" onClick={toggleChildren}>
                          {childrenText}
                          {childrenOpen ? (
                              <Icon icon={CaretUp} size="lg" color="textTertiary" />
                          ) : (
                              <Icon icon={CaretDown} size="lg" color="textTertiary" />
                          )}
                      </ColumnButtonWrapper>
                  )}
        </UnexpandedCardWrapper>
    );
}

function CardSkeleton({ extraDetails }: Pick<Props, 'extraDetails'>) {
    return (
        <CardWrapper>
            <PlatformIconsWrapper>
                <Skeleton.Avatar active size={16} />
            </PlatformIconsWrapper>
            <BodyWrapper>
                <MultiLineSkeleton numRows={extraDetails ? 3 : 2} />
            </BodyWrapper>
        </CardWrapper>
    );
}

function ColumnDropdownSkeleton() {
    return (
        <ColumnButtonWrapper>
            <MultiLineSkeleton numRows={1} />
        </ColumnButtonWrapper>
    );
}
