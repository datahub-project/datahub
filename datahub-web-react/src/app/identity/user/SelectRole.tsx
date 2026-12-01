import { useApolloClient } from '@apollo/client';
import { Loader, SimpleSelect, Text, Tooltip } from '@components';
import { User } from '@phosphor-icons/react/dist/csr/User';
import React, { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { SelectOption } from '@components/components/Select/types';

import AssignRoleConfirmation from '@app/identity/user/AssignRoleConfirmation';
import { mapRoleIcon } from '@app/identity/user/UserUtils';
import { clearRoleListCache } from '@app/permissions/roles/cacheUtils';

import { CorpUser, DataHubRole } from '@types';

const NO_ROLE_URN = 'urn:li:dataHubRole:NoRole';

type Props = {
    user: CorpUser;
    userRoleUrn: string;
    selectRoleOptions: Array<DataHubRole>;
    rolesLoading: boolean;
    rolesHasMore: boolean;
    rolesObserverRef: (node: HTMLDivElement | null) => void;
    rolesSearchQuery: string;
    setRolesSearchQuery: (query: string) => void;
    refetch?: () => void;
};

const RoleSelectWrapper = styled.span<{ $isNoRole: boolean }>`
    display: inline-block;
    ${(props) => (props.$isNoRole ? `color: ${props.theme.colors.textDisabled};` : '')}
`;

const RoleIcon = styled.span`
    margin-right: 6px;
    font-size: 12px;
`;

const LoadMoreSentinel = styled.div`
    display: flex;
    justify-content: center;
    padding: 8px;
`;

export default function SelectRole({
    user,
    userRoleUrn,
    selectRoleOptions,
    rolesLoading,
    rolesHasMore,
    rolesObserverRef,
    rolesSearchQuery,
    setRolesSearchQuery,
    refetch,
}: Props) {
    const { t } = useTranslation('entity.identity');
    const client = useApolloClient();
    const noRoleText = t('users.noRole');
    const rolesMap: Map<string, DataHubRole> = new Map();
    selectRoleOptions.forEach((role) => {
        rolesMap.set(role.urn, role);
    });
    const allSelectRoleOptions = [{ urn: NO_ROLE_URN, name: noRoleText }, ...selectRoleOptions];
    const selectOptions: SelectOption[] = allSelectRoleOptions.map((role) => ({
        value: role.urn,
        label: role.name,
    }));

    const renderOptionText = (option: SelectOption) => (
        <Tooltip title={option.value} placement="right">
            <span>
                <RoleIcon>{mapRoleIcon(option.label)}</RoleIcon>
                {option.label}
            </span>
        </Tooltip>
    );

    const defaultRoleUrn = userRoleUrn || NO_ROLE_URN;
    const [currentRoleUrn, setCurrentRoleUrn] = useState<string>(defaultRoleUrn);
    const [isViewingAssignRole, setIsViewingAssignRole] = useState(false);

    useEffect(() => {
        setCurrentRoleUrn(defaultRoleUrn);
    }, [defaultRoleUrn]);

    const onSelectRole = (roleUrn: string) => {
        setCurrentRoleUrn(roleUrn);
        setIsViewingAssignRole(true);
    };

    const onCancel = () => {
        setCurrentRoleUrn(defaultRoleUrn);
        setIsViewingAssignRole(false);
    };

    const onConfirm = () => {
        setIsViewingAssignRole(false);
        setTimeout(() => {
            refetch?.();
            clearRoleListCache(client); // Update roles.
        }, 3000);
    };

    const handleDropdownVisibleChange = (open: boolean) => {
        if (!open) {
            setRolesSearchQuery('');
        }
    };

    const renderOptionsFooter = () =>
        rolesHasMore && (
            <LoadMoreSentinel ref={rolesObserverRef}>
                <Loader size="xs" />
            </LoadMoreSentinel>
        );

    // wait for available roles to load on initial render
    if (!selectRoleOptions.length && !rolesSearchQuery && rolesLoading) return null;

    return (
        <>
            <RoleSelectWrapper $isNoRole={currentRoleUrn === NO_ROLE_URN}>
                <SimpleSelect
                    placeholder={
                        <>
                            <User style={{ marginRight: 6, fontSize: 12 }} />
                            {noRoleText}
                        </>
                    }
                    values={[currentRoleUrn]}
                    onUpdate={(values) => values[0] && onSelectRole(values[0])}
                    options={selectOptions}
                    renderCustomOptionText={renderOptionText}
                    showSearch
                    showClear={false}
                    filterResultsByQuery={false}
                    onSearchChange={setRolesSearchQuery}
                    onOpenChange={handleDropdownVisibleChange}
                    renderOptionsFooter={renderOptionsFooter}
                    isLoading={rolesLoading && !selectRoleOptions.length}
                    emptyState={<Text>{t('users.noRolesFound')}</Text>}
                    width="fit-content"
                    minWidth="105px"
                />
            </RoleSelectWrapper>
            <AssignRoleConfirmation
                open={isViewingAssignRole}
                roleToAssign={rolesMap.get(currentRoleUrn)}
                userUrn={user.urn}
                username={user.username}
                onClose={onCancel}
                onConfirm={onConfirm}
            />
        </>
    );
}
