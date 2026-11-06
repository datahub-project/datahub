import { AutoComplete, Modal, toast } from '@components';
import { Globe } from '@phosphor-icons/react/dist/csr/Globe';
import React, { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import AttributeBrowser from '@app/businessAttribute/AttributeBrowser';
import { handleBatchError } from '@app/entityV2/shared/utils';
import ClickOutside from '@app/sharedV2/ClickOutside';
import { ENTER_KEY_CODE } from '@app/sharedV2/constants';
import { useGetRecommendations } from '@app/sharedV2/recommendation';
import { useEnterKeyListener } from '@app/sharedV2/useEnterKeyListener';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useListBusinessAttributesQuery } from '@graphql/businessAttribute.generated';
import { useAddBusinessAttributeMutation, useRemoveBusinessAttributeMutation } from '@graphql/mutations.generated';
import { useGetSearchResultsLazyQuery } from '@graphql/search.generated';
import { Entity, EntityType, ResourceRefInput } from '@types';

enum OperationType {
    ADD,
    REMOVE,
}

const AttributeSelectWrapper = styled.div`
    width: 480px;
`;

const AttributeName = styled.span`
    margin-left: 5px;
`;

const BrowserWrapper = styled.div<{ isHidden: boolean; width?: string; maxHeight?: number }>`
    background-color: ${(props) => props.theme.colors.bg};
    border-radius: 5px;
    box-shadow: ${(props) => props.theme.colors.shadowLg};
    max-height: ${(props) => (props.maxHeight ? props.maxHeight : '380')}px;
    overflow: auto;
    position: absolute;
    transition: opacity 0.2s;
    width: ${(props) => (props.width ? props.width : '480px')};
    z-index: 1051;
    ${(props) =>
        props.isHidden &&
        `
        opacity: 0;
        height: 0;
    `}
`;

type EditAttributeModalProps = {
    open: boolean;
    onCloseModal: () => void;
    resources: ResourceRefInput[];
    type?: EntityType;
    operationType?: OperationType;
    onOkOverride?: (result: string) => void;
};

export default function EditBusinessAttributeModal({
    open,
    type = EntityType.BusinessAttribute,
    operationType = OperationType.ADD,
    onCloseModal,
    onOkOverride,
    resources,
}: EditAttributeModalProps) {
    const { t } = useTranslation('shared.business-attribute');
    const { t: tc } = useTranslation('common.actions');
    const entityRegistry = useEntityRegistry();
    // Text typed into the search input; undefined while not searching, so the input shows the selection.
    const [inputValue, setInputValue] = useState<string | undefined>();
    const [addBusinessAttributeMutation] = useAddBusinessAttributeMutation();
    const [removeBusinessAttributeMutation] = useRemoveBusinessAttributeMutation();
    const [isFocusedOnInput, setIsFocusedOnInput] = useState(false);
    const inputWrapperRef = useRef<HTMLDivElement>(null);
    const [urn, setUrn] = useState<string>('');
    const [disableAction, setDisableAction] = useState(false);
    const { recommendedData } = useGetRecommendations([EntityType.BusinessAttribute]);
    const [selectedAttribute, setSelectedAttribute] = useState<{ selectedUrn: string; name: string } | undefined>();
    const [attributeSearch, { data: attributeSearchData }] = useGetSearchResultsLazyQuery();
    const attributeSearchResults =
        attributeSearchData?.search?.searchResults?.map((searchResult) => searchResult.entity) || [];
    const { data: attributeData } = useListBusinessAttributesQuery({
        variables: {
            start: 0,
            count: 10,
            query: '',
        },
    });

    const handleSearch = (text: string) => {
        if (text.length > 0) {
            attributeSearch({
                variables: {
                    input: {
                        type,
                        query: text,
                        start: 0,
                        count: 10,
                    },
                },
            });
        }
    };

    const renderSearchResult = (entity: Entity) => {
        const displayName = entityRegistry.getDisplayName(entity.type, entity);
        return {
            value: entity.urn,
            name: displayName,
            label: (
                <div data-testid="business-attribute-option">
                    <Globe />
                    <AttributeName>{displayName}</AttributeName>
                </div>
            ),
        };
    };

    const attributeResult = !inputValue?.trim() ? recommendedData : attributeSearchResults;
    const attributeSearchOptions = attributeResult?.map((result) => {
        return renderSearchResult(result);
    });

    const blurInput = () => (document.activeElement as HTMLElement | null)?.blur();

    useEffect(() => {
        // Replaces the select's autoFocus, which the alchemy AutoComplete does not expose.
        inputWrapperRef.current?.querySelector('input')?.focus();
    }, []);

    // Handle the Enter press
    useEnterKeyListener({
        querySelectorToExecuteClick: '#addAttributeButton',
    });

    // When business attribute search result is selected, add the urn
    const onSelectValue = (selectedUrn: string) => {
        const selectedSearchOption = attributeSearchOptions?.find((option) => option.value === selectedUrn);
        setUrn(selectedUrn);
        if (selectedAttribute?.selectedUrn !== selectedUrn) {
            setSelectedAttribute({ selectedUrn, name: selectedSearchOption?.name ?? '' });
        }
        setInputValue(undefined);
        blurInput();
    };

    const addBusinessAttribute = () => {
        addBusinessAttributeMutation({
            variables: {
                input: {
                    businessAttributeUrn: urn,
                    resourceUrn: resources,
                },
            },
        })
            .then(({ errors }) => {
                if (!errors) {
                    toast.success(t('addSuccess'), { duration: 2 });
                }
            })
            .catch((e) => {
                toast.destroy();
                toast.error(t('addError', { error: e.message || '' }), { duration: 3 });
            })
            .finally(() => {
                setDisableAction(false);
                onCloseModal();
                setUrn('');
            });
    };

    const removeBusinessAttribute = () => {
        removeBusinessAttributeMutation({
            variables: {
                input: {
                    businessAttributeUrn: urn,
                    resourceUrn: [
                        {
                            resourceUrn: resources[0].resourceUrn,
                            subResource: resources[0].subResource,
                            subResourceType: resources[0].subResourceType,
                        },
                    ],
                },
            },
        })
            .then(({ errors }) => {
                if (!errors) {
                    toast.success(t('removeSuccess'), { duration: 2 });
                }
            })
            .catch((e) => {
                toast.destroy();
                const { content, duration } = handleBatchError(urn, e, {
                    content: t('removeError', { error: e.message || '' }),
                    duration: 3,
                });
                toast.error(content, { duration });
            })
            .finally(() => {
                setDisableAction(false);
                onCloseModal();
                setUrn('');
            });
    };

    const editBusinessAttribute = () => {
        if (operationType === OperationType.ADD) {
            addBusinessAttribute();
        } else {
            removeBusinessAttribute();
        }
    };

    const onOk = () => {
        if (onOkOverride) {
            onOkOverride(urn);
            return;
        }

        if (!resources) {
            onCloseModal();
            return;
        }
        setDisableAction(true);
        editBusinessAttribute();
    };

    function selectAttributeFromBrowser(selectedUrn: string, displayName: string) {
        setIsFocusedOnInput(false);
        setUrn(selectedUrn);
        setSelectedAttribute({ selectedUrn, name: displayName });
    }

    function handleBlur() {
        setInputValue(undefined);
    }

    function handleKeyDown(event: React.KeyboardEvent) {
        if (event.keyCode === ENTER_KEY_CODE) {
            blurInput();
        }
    }

    const isShowingAttributeBrowser = !inputValue?.trim() && type === EntityType.BusinessAttribute && isFocusedOnInput;

    return (
        <Modal
            title={
                operationType === OperationType.ADD
                    ? t('modal.addTitle', { entityName: entityRegistry.getEntityName(type) })
                    : t('modal.removeTitle', { entityName: entityRegistry.getEntityName(type) })
            }
            open={open}
            onCancel={onCloseModal}
            buttons={[
                {
                    text: tc('cancel'),
                    variant: 'text',
                    onClick: onCloseModal,
                },
                {
                    text: tc('done'),
                    variant: 'filled',
                    id: 'addAttributeButton',
                    buttonDataTestId: 'add-attribute-from-modal-btn',
                    onClick: onOk,
                    disabled: urn.length === 0 || disableAction,
                },
            ]}
        >
            <ClickOutside onClickOutside={() => setIsFocusedOnInput(false)}>
                {/* Focus, blur and Enter bubble from the inner input; tracked here to toggle the attribute browser. */}
                <AttributeSelectWrapper
                    ref={inputWrapperRef}
                    onFocus={() => setIsFocusedOnInput(true)}
                    onBlur={handleBlur}
                    onKeyDown={handleKeyDown}
                >
                    <AutoComplete
                        dataTestId="business-attribute-modal-input"
                        placeholder={t('searchPlaceholder', {
                            entityName: entityRegistry.getEntityName(type)?.toLowerCase(),
                        })}
                        filterOption={false}
                        defaultActiveFirstOption={false}
                        onSelect={(asset: string) => onSelectValue(asset)}
                        onSearch={(value: string) => {
                            handleSearch(value.trim());
                            setInputValue(value);
                        }}
                        value={inputValue ?? selectedAttribute?.name ?? ''}
                        options={attributeSearchOptions ?? []}
                        dropdownStyle={isShowingAttributeBrowser ? { display: 'none' } : {}}
                        style={{ width: '100%' }}
                        clickOutsideWidth="100%"
                    />
                </AttributeSelectWrapper>
                <BrowserWrapper isHidden={!isShowingAttributeBrowser}>
                    <AttributeBrowser
                        isSelecting
                        selectAttribute={selectAttributeFromBrowser}
                        attributeData={attributeData}
                    />
                </BrowserWrapper>
            </ClickOutside>
        </Modal>
    );
}
