import React, { useMemo } from 'react';
import styled from 'styled-components';

import PlatformIcon from '@app/sharedV2/icons/PlatformIcon';

type Props = {
    src: string;
    alt?: string;
    imgSize?: number;
    backgroundSize?: number;
    borderRadius?: number;
};

export const Icon = styled.div<{ background?: string; size: number; borderRadius: number }>`
    width: ${({ size }) => size}px;
    height: ${({ size }) => size}px;
    display: flex;
    background-color: ${({ background }) => background || 'transparent'};
    align-items: center;
    justify-content: center;
    border-radius: ${({ borderRadius }) => borderRadius}px;
    flex-shrink: 0;
`;

const DEFAULT_SIZE = 17;
const DEFAULT_BACKGROUND_SIZE = 25;
const DEFAULT_BORDER_RADIUS = 4;

// Platform logo on a background tinted from the logo; the tinting lives in the shared PlatformIcon.
const ImageWithColoredBackground = ({ src, alt, imgSize, backgroundSize, borderRadius }: Props) => {
    const containerSize = backgroundSize || DEFAULT_BACKGROUND_SIZE;
    const radius = borderRadius || DEFAULT_BORDER_RADIUS;
    const containerStyles = useMemo(
        () => ({
            width: `${containerSize}px`,
            height: `${containerSize}px`,
            padding: 0,
            borderRadius: `${radius}px`,
            flexShrink: 0,
        }),
        [containerSize, radius],
    );

    return (
        <PlatformIcon
            platform={null}
            customLogoUrl={src}
            alt={alt}
            size={imgSize || DEFAULT_SIZE}
            styles={containerStyles}
        />
    );
};

export default ImageWithColoredBackground;
