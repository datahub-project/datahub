import { Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { Actions } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/actions/Actions';
import { CloseButton } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/shared/CloseButton';
import { AssertionDescription } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/summary/AssertionDescription';
import { AssertionResultPill } from '@app/entityV2/shared/tabs/Dataset/Validations/assertion/profile/summary/shared/AssertionResultPill';
import { AssertionType } from '@src/types.generated';

import { Assertion, AssertionResult, DataContract } from '@types';

const Container = styled.div`
    display: flex;
    justify-content: space-between;
    align-items: start;
    padding: 20px 24px;
    border-bottom: 1px solid ${(props) => props.theme.colors.border};
    background-color: ${(props) => props.theme.colors.bgSurface};
`;

const NavBar = styled.div`
    display: flex;
    align-items: center;
    justify-content: space-between;
    border-bottom: 1px solid ${(props) => props.theme.colors.border};
`;

const Status = styled.div``;

const ActionsWrapper = styled.div`
    padding: 8px 0px;
`;

const Title = styled(Text).attrs({ type: 'div', size: 'lg', weight: 'semiBold' })`
    flex: 1;
    margin-right: 16px;
`;

type Props = {
    assertion: Assertion;
    contract?: DataContract;
    result?: AssertionResult;
    canEditContract: boolean;
    close: () => void;
    refetch: () => void;
};

// TODO: Add support for V2 styled actions: Delete, start, stop.
// TODO: Replace with the newer close Icon.
export const AssertionProfileHeader = ({ assertion, contract, result, canEditContract, close, refetch }: Props) => {
    const { t } = useTranslation('entity.profile.validations');
    const isFieldAssertion = assertion?.info?.type === AssertionType.Field;
    return (
        <>
            <NavBar>
                <CloseButton close={close} />
                <ActionsWrapper>
                    <Actions
                        assertion={assertion}
                        contract={contract}
                        canEditContract={canEditContract}
                        refetch={refetch}
                    />
                </ActionsWrapper>
            </NavBar>
            <Container>
                <Title>
                    {(assertion && (
                        <AssertionDescription
                            assertion={assertion}
                            options={{
                                noSecondarySpacing: isFieldAssertion,
                                showColumnTag: isFieldAssertion,
                            }}
                        />
                    )) ||
                        t('profile.assertionDetails')}
                </Title>
                <Status>
                    <AssertionResultPill result={result} />
                </Status>
            </Container>
        </>
    );
};
