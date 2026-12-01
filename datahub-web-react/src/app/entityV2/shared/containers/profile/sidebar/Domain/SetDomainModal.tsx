import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';

import domainAutocompleteOptions from '@app/domainV2/DomainAutocompleteOptions';
import DomainNavigator from '@app/domainV2/nestedDomains/domainNavigator/DomainNavigator';
import { useEntityContext } from '@app/entityV2/shared/EntityContext';
import { handleBatchError } from '@app/entityV2/shared/utils';
import ClickOutside from '@app/sharedV2/ClickOutside';
import { useReloadableContext } from '@app/sharedV2/reloadableContext/hooks/useReloadableContext';
import { ReloadableKeyTypeNamespace } from '@app/sharedV2/reloadableContext/types';
import { getReloadableKeyType } from '@app/sharedV2/reloadableContext/utils';
import { BrowserWrapper } from '@app/sharedV2/tags/BrowserWrapper';
import { useEnterKeyListener } from '@app/sharedV2/useEnterKeyListener';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { AutoComplete, EmptyState, Input, Modal, toast } from '@src/alchemy-components';
import analytics, { EntityActionType, EventType } from '@src/app/analytics';
import { getModalDomContainer } from '@src/utils/focus';

import { useBatchSetDomainMutation } from '@graphql/mutations.generated';
import { useGetAutoCompleteResultsLazyQuery } from '@graphql/search.generated';
import { DataHubPageModuleType, Domain, Entity, EntityType } from '@types';

type Props = {
    urns: string[];
    onCloseModal: () => void;
    refetch?: () => Promise<any>;
    defaultValue?: { urn: string; entity?: Entity | null };
    onOkOverride?: (result: string) => void;
    titleOverride?: string;
};

type SelectedDomain = {
    displayName: string;
    type: EntityType;
    urn: string;
};

export const SetDomainModal = ({ urns, onCloseModal, refetch, defaultValue, onOkOverride, titleOverride }: Props) => {
    const { t } = useTranslation('entity.shared.containers');
    const { t: tc } = useTranslation('common.actions');
    const { reloadByKeyType } = useReloadableContext();
    const entityRegistry = useEntityRegistry();
    const { entityType } = useEntityContext();
    const [isFocusedOnInput, setIsFocusedOnInput] = useState(false);
    // Text typed into the search input; undefined while not searching, so the input shows the selected domain.
    const [inputValue, setInputValue] = useState<string | undefined>();
    const [selectedDomain, setSelectedDomain] = useState<SelectedDomain | undefined>(
        defaultValue
            ? {
                  displayName: entityRegistry.getDisplayName(EntityType.Domain, defaultValue?.entity),
                  type: EntityType.Domain,
                  urn: defaultValue?.urn,
              }
            : undefined,
    );
    const [domainSearch, { data: domainSearchData, loading: searchLoading }] = useGetAutoCompleteResultsLazyQuery();
    const domainSearchResults: Entity[] = domainSearchData?.autoComplete?.entities || [];

    const [batchSetDomainMutation] = useBatchSetDomainMutation();
    const isShowingDomainNavigator = !inputValue?.trim() && isFocusedOnInput;

    const onModalClose = () => {
        setInputValue(undefined);
        setSelectedDomain(undefined);
        onCloseModal();
    };

    const handleSearch = (text: string) => {
        if (text) {
            domainSearch({
                variables: {
                    input: {
                        type: EntityType.Domain,
                        query: text,
                        limit: 5,
                    },
                },
            });
        }
    };

    const domainResult = !inputValue?.trim() ? [] : domainSearchResults;

    const onSelectDomain = (newUrn: string) => {
        (document.activeElement as HTMLElement | null)?.blur();
        setIsFocusedOnInput(false);
        setInputValue(undefined);
        const filteredDomains = domainResult?.filter((entity) => entity.urn === newUrn).map((entity) => entity) || [];
        if (filteredDomains.length) {
            const domain = filteredDomains[0];
            setSelectedDomain({
                displayName: entityRegistry.getDisplayName(EntityType.Domain, domain),
                type: EntityType.Domain,
                urn: newUrn,
            });
        }
    };

    function selectDomainFromBrowser(domain: Domain) {
        setIsFocusedOnInput(false);
        setSelectedDomain({
            displayName: entityRegistry.getDisplayName(EntityType.Domain, domain),
            type: EntityType.Domain,
            urn: domain.urn,
        });
    }

    const sendAnalytics = () => {
        const isBatchAction = urns.length > 1;

        if (isBatchAction) {
            analytics.event({
                type: EventType.BatchEntityActionEvent,
                actionType: EntityActionType.SetDomain,
                entityUrns: urns,
            });
        } else {
            analytics.event({
                type: EventType.EntityActionEvent,
                actionType: EntityActionType.SetDomain,
                entityType,
                entityUrn: urns[0],
            });
        }
    };

    const onOk = () => {
        if (!selectedDomain) {
            return;
        }

        if (onOkOverride) {
            onOkOverride(selectedDomain?.urn);
            return;
        }

        batchSetDomainMutation({
            variables: {
                input: {
                    resources: [...urns.map((urn) => ({ resourceUrn: urn }))],
                    domainUrn: selectedDomain.urn,
                },
            },
        })
            .then(({ errors }) => {
                if (!errors) {
                    toast.success(t('sidebar.domain.updatedSuccess'), { duration: 2 });
                    refetch?.();
                    sendAnalytics();
                    onModalClose();
                    setSelectedDomain(undefined);
                    // Reload modules
                    // Assets - as assets module in domain summary tab could be updated
                    reloadByKeyType(
                        [getReloadableKeyType(ReloadableKeyTypeNamespace.MODULE, DataHubPageModuleType.Assets)],
                        3000,
                    );
                    // DataProduct - as data products module in domain summary tab could be updated
                    if (entityType === EntityType.DataProduct) {
                        reloadByKeyType(
                            [
                                getReloadableKeyType(
                                    ReloadableKeyTypeNamespace.MODULE,
                                    DataHubPageModuleType.DataProducts,
                                ),
                            ],
                            3000,
                        );
                    }
                }
            })
            .catch((e) => {
                toast.destroy();
                const batchError = handleBatchError(urns, e, {
                    content: t('sidebar.domain.addFailed', { message: e.message || '' }),
                    duration: 3,
                });
                toast.error(batchError.content, { duration: batchError.duration });
            });
    };

    const selectValue = inputValue ?? selectedDomain?.displayName ?? '';

    // Handle the Enter press
    useEnterKeyListener({
        querySelectorToExecuteClick: '#setDomainButton',
    });

    function handleBlur() {
        setInputValue(undefined);
    }

    function handleClickOutside() {
        // delay closing the domain navigator so we don't get a UI "flash" between showing search results and navigator
        setTimeout(() => setIsFocusedOnInput(false), 0);
    }

    return (
        <Modal
            title={titleOverride || t('sidebar.domain.setModalTitle')}
            open
            onCancel={onModalClose}
            buttons={[
                {
                    text: tc('cancel'),
                    variant: 'text',
                    onClick: onModalClose,
                    buttonDataTestId: 'cancel-button',
                },
                {
                    text: tc('save'),
                    variant: 'filled',
                    disabled: selectedDomain === undefined,
                    onClick: onOk,
                    id: 'setDomainButton',
                    buttonDataTestId: 'submit-button',
                },
            ]}
            getContainer={getModalDomContainer}
            data-testid="set-domain-modal"
        >
            <ClickOutside onClickOutside={handleClickOutside}>
                {/* Focus and blur bubble from the inner input; tracked here to toggle the domain browser. */}
                <div onFocus={() => setIsFocusedOnInput(true)} onBlur={handleBlur}>
                    <AutoComplete
                        style={{ width: '100%' }}
                        filterOption={false}
                        defaultActiveFirstOption={false}
                        onSelect={(domainUrn: string) => onSelectDomain(domainUrn)}
                        onSearch={(value: string) => {
                            handleSearch(value.trim());
                            setInputValue(value);
                        }}
                        value={selectValue}
                        dropdownStyle={isShowingDomainNavigator ? { display: 'none' } : {}}
                        notFoundContent={<EmptyState title={t('sidebar.domain.emptyText')} size="sm" />}
                        options={domainAutocompleteOptions(domainResult, searchLoading, entityRegistry)}
                        dataTestId="set-domain-select"
                        clickOutsideWidth="100%"
                    >
                        <Input autoFocus placeholder={t('sidebar.domain.searchPlaceholder')} />
                    </AutoComplete>
                </div>
                <BrowserWrapper isHidden={!isShowingDomainNavigator}>
                    <DomainNavigator selectDomainOverride={selectDomainFromBrowser} />
                </BrowserWrapper>
            </ClickOutside>
        </Modal>
    );
};
