import { Button, Modal, Text, Tooltip, toast } from '@components';
import React, { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import analytics, { EventType } from '@app/analytics';
import { INVITE_TOKEN_PARAM, buildAuthTokenLink } from '@app/auth/authTokenUrl';
import { useUserContext } from '@app/context/useUserContext';
import SimpleSelectRole from '@app/identity/user/SimpleSelectRole';
import { PageRoutes } from '@conf/Global';

import { useCreateInviteTokenMutation } from '@graphql/mutations.generated';
import { useGetInviteTokenQuery } from '@graphql/role.generated';
import { DataHubRole } from '@types';

const ModalSection = styled.div`
    display: flex;
    flex-direction: column;
    padding-bottom: 12px;
`;

const ModalSectionFooter = styled(Text)`
    &&&& {
        padding: 0px;
        margin: 0px;
        margin-bottom: 4px;
    }
`;

const InviteLinkDiv = styled.div`
    margin-top: -12px;
    display: flex;
    flex-direction: row;
    justify-content: space-between;
    gap: 10px;
    align-items: center;
`;

const ActionsContainer = styled.div`
    display: flex;
    gap: 10px;
`;

const InfoContainer = styled.div`
    display: flex;
    align-items: center;
    gap: 10px;
`;

const CopyText = styled(Text)`
    display: flex;
    gap: 10px;
    align-items: center;
    flex: 1;
`;

type Props = {
    open: boolean;
    onClose: () => void;
};

export default function ViewInviteTokenModal({ open, onClose }: Props) {
    const { t } = useTranslation('entity.identity');
    const { t: tc } = useTranslation('common.actions');
    const baseUrl = window.location.origin;
    const { loaded: privilegesLoaded, platformPrivileges } = useUserContext();
    const canManagePolicies = platformPrivileges?.managePolicies || false;
    const [selectedRole, setSelectedRole] = useState<DataHubRole>();
    const roleUrn = canManagePolicies ? selectedRole?.urn : undefined;

    // Privileges load asynchronously. Querying before they arrive treats a policy manager as
    // credentials-only and flashes a role-less link.
    const { data: getInviteTokenData } = useGetInviteTokenQuery({
        skip: !open || !privilegesLoaded,
        variables: { input: { roleUrn } },
    });

    const [inviteToken, setInviteToken] = useState<string>(getInviteTokenData?.getInviteToken?.inviteToken || '');

    const [expiresAt, setExpiresAt] = useState<number | null | undefined>(
        getInviteTokenData?.getInviteToken?.expiresAt,
    );

    const [createInviteTokenMutation] = useCreateInviteTokenMutation();

    useEffect(() => {
        if (getInviteTokenData?.getInviteToken?.inviteToken) {
            setInviteToken(getInviteTokenData.getInviteToken.inviteToken);
            setExpiresAt(getInviteTokenData.getInviteToken.expiresAt);
        }
    }, [getInviteTokenData]);

    const createInviteToken = (inviteRoleUrn?: string) => {
        createInviteTokenMutation({
            variables: {
                input: {
                    roleUrn: inviteRoleUrn,
                },
            },
        })
            .then(({ data, errors }) => {
                if (!errors) {
                    analytics.event({
                        type: EventType.CreateInviteLinkEvent,
                        roleUrn: inviteRoleUrn,
                    });
                    setInviteToken(data?.createInviteToken?.inviteToken || '');
                    setExpiresAt(data?.createInviteToken?.expiresAt);
                    toast.success(t('inviteToken.generateSuccess'));
                }
            })
            .catch((e) => {
                toast.destroy();
                toast.error(t('inviteToken.createError', { roleName: selectedRole?.name, error: e.message || '' }), {
                    duration: 3,
                });
            });
    };

    const inviteLink = buildAuthTokenLink(baseUrl, PageRoutes.SIGN_UP, INVITE_TOKEN_PARAM, inviteToken);

    return (
        <Modal
            width={950}
            footer={null}
            buttons={[]}
            title={t('inviteToken.modalTitle')}
            open={open}
            onCancel={onClose}
        >
            <ModalSection>
                {privilegesLoaded && (
                    <>
                        <InviteLinkDiv>
                            <InfoContainer>
                                {canManagePolicies && (
                                    <SimpleSelectRole
                                        selectedRole={selectedRole}
                                        onRoleSelect={setSelectedRole}
                                        placeholder={t('inviteToken.noRole')}
                                        size="md"
                                    />
                                )}
                                <CopyText type="span">
                                    <pre className="meticulous-ignore">{inviteLink}</pre>
                                </CopyText>
                            </InfoContainer>
                            <ActionsContainer>
                                <Tooltip title={t('inviteToken.copyTooltip')}>
                                    <Button
                                        onClick={() => {
                                            navigator.clipboard.writeText(inviteLink);
                                            toast.success(t('inviteToken.copiedSuccess'));
                                        }}
                                    >
                                        {tc('copy')}
                                    </Button>
                                </Tooltip>
                                <Tooltip title={t('inviteToken.generateNewLinkTooltip')}>
                                    <Button
                                        variant="outline"
                                        onClick={() => {
                                            createInviteToken(roleUrn);
                                        }}
                                    >
                                        {tc('refresh')}
                                    </Button>
                                </Tooltip>
                            </ActionsContainer>
                        </InviteLinkDiv>
                        <ModalSectionFooter color="textSecondary">
                            {t(canManagePolicies ? 'inviteToken.footerText' : 'inviteToken.footerTextNoRole')}
                        </ModalSectionFooter>
                        {expiresAt ? (
                            <ModalSectionFooter color="textSecondary">
                                {t('inviteToken.expiresAt', {
                                    date: new Date(expiresAt).toLocaleString(undefined, {
                                        dateStyle: 'medium',
                                        timeStyle: 'short',
                                    }),
                                })}
                            </ModalSectionFooter>
                        ) : null}
                    </>
                )}
            </ModalSection>
        </Modal>
    );
}
