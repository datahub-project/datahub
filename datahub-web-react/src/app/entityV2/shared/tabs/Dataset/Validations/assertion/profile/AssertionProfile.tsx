import React from 'react';
import { useTranslation } from 'react-i18next';

import { AssertionProfileFooter } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/AssertionProfileFooter';
import { AssertionProfileHeader } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/AssertionProfileHeader';
import { AssertionProfileHeaderLoading } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/AssertionProfileHeaderLoading';
import { AssertionTabs } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/AssertionTabs';
import { AssertionSummaryTab } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/summary/AssertionSummaryTab';
import useCanEditDataContract from '@app/entityV2/shared/tabs/Dataset/Validations/contract/useCanEditDataContract';
import { useGetAssertionWithRunEventsQuery } from '@src/graphql/assertion.generated';

import { Assertion, DataContract } from '@types';

enum TabType {
    Summary = 'Summary',
    Settings = 'Settings',
}

type Props = {
    urn: string;
    contract?: DataContract; // TODO: ideally this would be a field available on the assertion itself.
    contractLoading?: boolean;
    close: () => void;
    refetch?: () => void;
};

// TODO: Handling Loading Errors.

export const AssertionProfile = ({ urn, contract, contractLoading = false, close, refetch }: Props) => {
    const { t } = useTranslation('entity.profile.validations');
    const { canEdit: canEditContract } = useCanEditDataContract();
    const {
        data,
        loading,
        refetch: localRefetch,
    } = useGetAssertionWithRunEventsQuery({ variables: { assertionUrn: urn } });
    const assertion = data?.assertion as Assertion;
    const result = assertion?.runEvents?.runEvents[0]?.result;

    const fullRefetch = () => {
        localRefetch();
        refetch?.();
    };

    const tabs = [
        {
            key: TabType.Summary,
            label: t('profile.summaryTab'),
            content: <AssertionSummaryTab loading={loading} assertion={assertion} />,
        },
    ];

    return (
        <>
            {((loading || contractLoading) && <AssertionProfileHeaderLoading />) || (
                <AssertionProfileHeader
                    assertion={assertion}
                    contract={contract}
                    result={result || undefined}
                    canEditContract={canEditContract}
                    refetch={fullRefetch}
                    close={close}
                />
            )}
            <AssertionTabs defaultSelectedTab={TabType.Summary} tabs={tabs} />
            <AssertionProfileFooter />
        </>
    );
};
