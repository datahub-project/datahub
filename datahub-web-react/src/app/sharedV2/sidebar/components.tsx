import { CaretRight } from '@phosphor-icons/react/dist/csr/CaretRight';
import React from 'react';

import { RotatingButton } from '@app/sharedV2/components';

export function RotatingTriangle({
    isOpen,
    onClick,
    dataTestId,
}: {
    isOpen: boolean;
    onClick?: () => void;
    dataTestId?: string;
}) {
    return (
        <RotatingButton
            variant="text"
            color="gray"
            size="sm"
            isCircle
            deg={isOpen ? 90 : 0}
            icon={{ icon: CaretRight, size: 'inherit' }}
            onClick={onClick}
            data-testid={dataTestId}
        />
    );
}
