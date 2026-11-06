import { Pill, Tooltip } from '@components';
import React from 'react';

type Props = {
    text: React.ReactNode;
    tip?: React.ReactNode;
    selected: boolean;
    onSelect: () => void;
};

export const SelectablePill = ({ text, tip, selected, onSelect }: Props) => {
    return (
        <Tooltip title={tip} placement="left" showArrow={false}>
            <Pill
                label={typeof text === 'string' ? text : ''}
                labelNode={typeof text === 'string' ? undefined : text}
                variant={selected ? 'filled' : 'outline'}
                color={selected ? 'primary' : 'gray'}
                clickable
                onPillClick={onSelect}
            />
        </Tooltip>
    );
};
