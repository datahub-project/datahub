import React from 'react';

import ActorPill from '@app/sharedV2/owners/ActorPill';

import { Owner } from '@types';

interface Props {
    owner: Owner;
}

const OwnerDetail = ({ owner }: Props) => {
    return <ActorPill actor={owner.owner} />;
};

export default OwnerDetail;
