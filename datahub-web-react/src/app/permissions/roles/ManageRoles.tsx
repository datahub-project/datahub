import { Avatar, Button, Modal, Pagination, Pill, SearchBar, Table, Text, Tooltip, toast } from '@components';
import * as QueryString from 'query-string';
import React, { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useLocation } from 'react-router';
import styled, { useTheme } from 'styled-components';

import { AvatarItemProps, AvatarType } from '@components/components/AvatarStack/types';

import analytics, { EventType } from '@app/analytics';
import { ActorsSearchSelect } from '@app/entityV2/shared/EntitySearchSelect/ActorsSearchSelect';
import { clearUserListCache } from '@app/identity/user/cacheUtils';
import { OnboardingTour } from '@app/onboarding/OnboardingTour';
import { ROLES_INTRO_ID } from '@app/onboarding/config/RolesOnboardingConfig';
import RoleDetailsModal from '@app/permissions/roles/RoleDetailsModal';
import { getRolePolicies, getRoleUsers } from '@app/permissions/roles/roles.utils';
import AvatarStackWithHover from '@app/sharedV2/avatar/AvatarStackWithHover';
import { DEBOUNCE_SEARCH_MS } from '@app/sharedV2/constants';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useBatchAssignRoleMutation } from '@graphql/mutations.generated';
import { useListRolesQuery } from '@graphql/role.generated';
import { DataHubRole, EntityType } from '@types';

const TableScrollContainer = styled.div`
    flex: 1;
    display: flex;
    flex-direction: column;
    min-height: 0;
    overflow: auto;
`;

const PaginationContainer = styled.div`
    display: flex;
    justify-content: center;
`;

const RoleName = styled(Text).attrs({ type: 'span', size: 'inherit', weight: 'bold', lineHeight: 'normal' })``;

const PageContainer = styled.div`
    width: 100%;
    flex: 1;
    min-height: 0;
    display: flex;
    flex-direction: column;
    gap: 16px;
    padding-top: 16px;
    overflow: hidden;
`;

const ActionsContainer = styled.div`
    display: flex;
    justify-content: flex-end;
`;

const PillsContainer = styled.div`
    display: flex;
    flex-wrap: wrap;
    gap: 4px;
`;

const EmptyContainer = styled.div`
    display: flex;
    justify-content: center;
    align-items: center;
    padding: 40px;
`;

const DEFAULT_PAGE_SIZE = 10;

export const ManageRoles = () => {
    const { t } = useTranslation('settings.permissions');
    const { t: tc } = useTranslation('common.actions');
    const entityRegistry = useEntityRegistry();
    const theme = useTheme();
    const location = useLocation();
    const params = QueryString.parse(location.search, { arrayFormat: 'comma' });
    const paramsQuery = (params?.query as string) || undefined;
    const [query, setQuery] = useState<undefined | string>(undefined);
    const [isBatchAddRolesModalVisible, setIsBatchAddRolesModalVisible] = useState(false);
    const [focusRole, setFocusRole] = useState<DataHubRole>();
    const [showViewRoleModal, setShowViewRoleModal] = useState(false);
    const [selectedUserUrns, setSelectedUserUrns] = useState<string[]>([]);
    useEffect(() => setQuery(paramsQuery), [paramsQuery]);

    // Role list paging.
    const [page, setPage] = useState(1);
    const pageSize = DEFAULT_PAGE_SIZE;
    const start = (page - 1) * pageSize;

    const {
        loading: rolesLoading,
        error: rolesError,
        data: rolesData,
        refetch: rolesRefetch,
    } = useListRolesQuery({
        variables: {
            input: {
                start,
                count: pageSize,
                query,
            },
        },
        fetchPolicy: (query?.length || 0) > 0 ? 'no-cache' : 'cache-first',
    });

    useEffect(() => {
        if (rolesError) {
            toast.error(t('roles.loadError'), { duration: 3, key: 'manage-roles-load-error' });
        }
    }, [rolesError, t]);

    const totalRoles = rolesData?.listRoles?.total || 0;
    const roles = useMemo(() => rolesData?.listRoles?.roles || [], [rolesData]);
    const onViewRole = (role: DataHubRole) => {
        setFocusRole(role);
        setShowViewRoleModal(true);
    };
    const resetRoleState = () => {
        setIsBatchAddRolesModalVisible(false);
        setShowViewRoleModal(false);
        setFocusRole(undefined);
        setSelectedUserUrns([]);
    };

    const [batchAssignRoleMutation, { client }] = useBatchAssignRoleMutation();
    // eslint-disable-next-line
    const batchAssignRole = (actorUrns: Array<string>) => {
        if (!focusRole || !focusRole.urn) {
            return;
        }
        batchAssignRoleMutation({
            variables: {
                input: {
                    roleUrn: focusRole?.urn,
                    actors: actorUrns,
                },
            },
        })
            .then(({ errors }) => {
                if (!errors) {
                    analytics.event({
                        type: EventType.BatchSelectUserRoleEvent,
                        roleUrn: focusRole?.urn,
                        userUrns: actorUrns,
                    });
                    toast.success(t('roles.assignSuccess'), { duration: 2 });
                    setTimeout(() => {
                        rolesRefetch();
                        clearUserListCache(client);
                    }, 3000);
                }
            })
            .catch((e) => {
                toast.error(t('roles.assignError', { error: e.message || '' }), { duration: 3 });
            })
            .finally(() => {
                resetRoleState();
            });
    };

    const onChangePage = (newPage: number) => {
        setPage(newPage);
    };

    const tableColumns = [
        {
            title: t('column.name'),
            key: 'name',
            width: '15%',
            render: (record: any) => (
                <RoleName style={{ color: record?.editable ? theme.colors.text : theme.colors.textSecondary }}>
                    {record?.name}
                </RoleName>
            ),
        },
        {
            title: t('column.description'),
            key: 'description',
            width: '25%',
            render: (record: any) => record?.description || '',
        },
        {
            title: t('usersLabel'),
            key: 'users',
            width: '15%',
            render: (record: any) => {
                const allUsers: AvatarItemProps[] = (record?.users || []).map((u) => ({
                    name: entityRegistry.getDisplayName(
                        u.urn?.startsWith('urn:li:corpGroup') ? EntityType.CorpGroup : EntityType.CorpUser,
                        u,
                    ),
                    imageUrl: u?.editableProperties?.pictureLink || u?.editableInfo?.pictureLink || undefined,
                    urn: u?.urn,
                    type: u.urn?.startsWith('urn:li:corpGroup') ? AvatarType.group : AvatarType.user,
                }));

                const totalUsers = record?.totalUsers || allUsers.length;

                if (!allUsers.length) {
                    return null;
                }

                if (totalUsers === 1) {
                    return (
                        <Tooltip title={allUsers[0].name}>
                            <Avatar
                                name={allUsers[0].name}
                                imageUrl={allUsers[0].imageUrl}
                                type={allUsers[0].type}
                                size="sm"
                                showInPill
                            />
                        </Tooltip>
                    );
                }

                return (
                    <AvatarStackWithHover
                        avatars={allUsers}
                        maxToShow={5}
                        size="sm"
                        showRemainingNumber
                        totalCount={totalUsers}
                        entityRegistry={entityRegistry as any}
                        title={t('usersLabel')}
                    />
                );
            },
        },
        {
            title: t('roleColumnPolicies'),
            key: 'policies',
            width: '35%',
            render: (record: any) => {
                const policyList = record?.policies || [];
                if (!policyList.length) {
                    return null;
                }
                return (
                    <PillsContainer>
                        {policyList.map((policy) => (
                            <Pill
                                key={policy.urn}
                                label={policy?.name || ''}
                                variant="outline"
                                color="gray"
                                size="sm"
                                clickable={false}
                            />
                        ))}
                    </PillsContainer>
                );
            },
        },
        {
            title: '',
            key: 'actions',
            width: '10%',
            alignment: 'right' as const,
            render: (record: any) => (
                <ActionsContainer>
                    <Button
                        variant="text"
                        onClick={(e) => {
                            e.stopPropagation();
                            setIsBatchAddRolesModalVisible(true);
                            setFocusRole(record.role);
                        }}
                    >
                        {t('roles.assignUsersButton')}
                    </Button>
                </ActionsContainer>
            ),
        },
    ];

    const tableData = roles?.map((role) => ({
        role,
        urn: role?.urn,
        type: role?.type,
        description: role?.description,
        name: role?.name,
        users: getRoleUsers(role),
        totalUsers: role?.users?.total || 0,
        policies: getRolePolicies(role),
    }));

    return (
        <PageContainer>
            <OnboardingTour stepIds={[ROLES_INTRO_ID]} />
            <SearchBar
                placeholder={t('searchRolesPlaceholder')}
                value={query || ''}
                onChange={(value) => {
                    // SearchBar's debounce also fires once on mount with an empty value.
                    // Normalizing '' to undefined makes that a no-op against the initial state
                    // instead of a redundant `query: ""` network fetch, and lets clearing the box
                    // fall back to the cached first page.
                    const nextQuery = value || undefined;
                    if (nextQuery === query) {
                        return;
                    }
                    setPage(1);
                    setQuery(nextQuery);
                }}
                debounceDelay={DEBOUNCE_SEARCH_MS}
                width="300px"
                allowClear
            />
            {isBatchAddRolesModalVisible && (
                <Modal
                    title={t('roles.assignTitle', { roleName: focusRole?.name })}
                    onCancel={resetRoleState}
                    buttons={[
                        { text: tc('cancel'), variant: 'text', onClick: resetRoleState },
                        {
                            text: tc('assign'),
                            variant: 'filled',
                            disabled: selectedUserUrns.length === 0,
                            onClick: () => batchAssignRole(selectedUserUrns),
                        },
                    ]}
                >
                    <ActorsSearchSelect
                        selectedActorUrns={selectedUserUrns}
                        onUpdate={(actors) => setSelectedUserUrns(actors.map((a) => a.urn))}
                        placeholder={t('roles.searchUsersPlaceholder')}
                    />
                </Modal>
            )}
            <TableScrollContainer>
                {!rolesLoading && tableData?.length === 0 ? (
                    <EmptyContainer>
                        <Text size="md" color="gray">
                            {t('roles.empty')}
                        </Text>
                    </EmptyContainer>
                ) : (
                    <Table
                        columns={tableColumns}
                        data={tableData || []}
                        rowKey="urn"
                        isScrollable
                        isLoading={rolesLoading}
                        style={{ tableLayout: 'fixed' }}
                        onRowClick={(record: any) => onViewRole(record.role)}
                    />
                )}
            </TableScrollContainer>
            <PaginationContainer>
                <Pagination currentPage={page} itemsPerPage={pageSize} total={totalRoles} onPageChange={onChangePage} />
            </PaginationContainer>
            <RoleDetailsModal role={focusRole as DataHubRole} open={showViewRoleModal} onClose={resetRoleState} />
        </PageContainer>
    );
};
