import { Drawer } from '@components';
import React from 'react';

import { AssertionProfile } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/AssertionProfile';

import { DataContract } from '@types';

type Props = {
    urn: string;
    contract?: DataContract;
    contractLoading?: boolean;
    closeDrawer: () => void;
    refetch?: () => void;
};

export const AssertionProfileDrawer = ({ urn, contract, contractLoading, closeDrawer, refetch }: Props) => {
    return (
        <Drawer width={600} open showHeader={false} bodyPadding={0} onClose={closeDrawer}>
            <AssertionProfile
                urn={urn}
                contract={contract}
                contractLoading={contractLoading}
                close={closeDrawer}
                refetch={refetch}
            />
        </Drawer>
    );
};
