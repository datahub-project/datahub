import { useParentSize } from '@visx/responsive';
import React, { ReactNode } from 'react';

type Props = {
    children: (size: { width: number }) => ReactNode;
};

const style = { width: '100%', height: '100%', position: 'relative' } as const;

/**
 * Measures its width and renders children in normal flow, so they set its height.
 * visx 4's ParentSize puts children in an absolute box; under an auto-height parent that collapses to 0.
 */
export function ParentWidth({ children }: Props) {
    const { parentRef, width } = useParentSize({ ignoreDimensions: ['height', 'top', 'left'] });

    return (
        <div ref={parentRef} style={style}>
            {children({ width })}
        </div>
    );
}
