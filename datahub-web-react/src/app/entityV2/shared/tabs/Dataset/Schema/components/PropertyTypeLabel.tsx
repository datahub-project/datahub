import { Pill } from '@components';
import React, { forwardRef } from 'react';
import styled from 'styled-components';

import { TypeData } from '@app/entityV2/shared/tabs/Properties/types';
import { truncate } from '@app/entityV2/shared/utils';
import { capitalizeFirstLetterOnly } from '@app/sharedV2/textUtil';

import { DataTypeEntity, SchemaFieldDataType } from '@types';

type Props = {
    type: TypeData;
    dataType?: DataTypeEntity;
    displayTransparent?: boolean;
};

const StyledPill = styled(Pill)<{ $displayTransparent?: boolean }>`
    margin: 4px 0 4px 8px;
    ${(props) => props.$displayTransparent && 'background-color: transparent; border-color: transparent;'}
`;

type PropertyTypeBadgeProps = {
    count: string;
    displayTransparent?: boolean;
    className?: string;
};

// Forwards its ref so it can be a Tooltip child.
export const PropertyTypeBadge = forwardRef<HTMLDivElement, PropertyTypeBadgeProps>(
    ({ count, displayTransparent, className, ...rest }, ref) => (
        <StyledPill
            ref={ref}
            label={count}
            variant="outline"
            color="gray"
            size="sm"
            clickable={false}
            className={className}
            $displayTransparent={displayTransparent}
            {...rest}
        />
    ),
);
PropertyTypeBadge.displayName = 'PropertyTypeBadge';

export default function PropertyTypeLabel({ type, dataType, displayTransparent }: Props) {
    // if unable to match type to DataHub, display native type info by default
    const { nativeDataType } = type;
    const nativeFallback = type.type === SchemaFieldDataType.Null;

    const typeText =
        dataType?.info?.displayName ||
        dataType?.info?.type ||
        (nativeFallback ? truncate(250, nativeDataType) : type.type);

    return (
        <PropertyTypeBadge count={capitalizeFirstLetterOnly(typeText) ?? ''} displayTransparent={displayTransparent} />
    );
}
