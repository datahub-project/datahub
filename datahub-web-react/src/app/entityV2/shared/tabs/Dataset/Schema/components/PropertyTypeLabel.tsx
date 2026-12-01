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

const StyledPill = styled(Pill)`
    margin: 4px 0 4px 8px;
`;

type PropertyTypeBadgeProps = {
    count: string;
    /** @deprecated No longer changes the look: the badge always renders as an outline Pill. */
    displayTransparent?: boolean;
    className?: string;
};

// Forwards its ref so it can be a Tooltip child.
export const PropertyTypeBadge = forwardRef<HTMLDivElement, PropertyTypeBadgeProps>(
    // eslint-disable-next-line @typescript-eslint/no-unused-vars
    ({ count, displayTransparent, className, ...rest }, ref) => (
        <StyledPill
            ref={ref}
            label={count}
            variant="outline"
            color="gray"
            size="sm"
            clickable={false}
            className={className}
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
