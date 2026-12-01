import { Popover } from '@components';
import React from 'react';
import styled from 'styled-components';

import ActorPill from '@app/sharedV2/owners/ActorPill';

import { OwnerType } from '@types';

type Props = {
    actor: OwnerType;
    popOver?: React.ReactNode;
    closable?: boolean | undefined;
    onClose?: () => void;
};

const PillWrapper = styled.div`
    display: inline-flex;
    margin-bottom: 8px;
`;

export const ExpandedActor = ({ actor, popOver, closable, onClose }: Props) => {
    const pill = <ActorPill actor={actor} onClose={closable ? () => onClose?.() : undefined} />;

    return (
        <PillWrapper>
            {popOver ? (
                <Popover overlayStyle={{ maxWidth: 200 }} placement="left" content={popOver}>
                    {pill}
                </Popover>
            ) : (
                pill
            )}
        </PillWrapper>
    );
};
