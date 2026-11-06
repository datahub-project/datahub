import { AutoComplete, Input } from '@components';
import React, { useEffect, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import domainAutocompleteOptions from '@app/domainV2/DomainAutocompleteOptions';
import DomainNavigator from '@app/domainV2/nestedDomains/domainNavigator/DomainNavigator';
import useParentSelector from '@app/entityV2/shared/EntityDropdown/useParentSelector';
import ClickOutside from '@app/sharedV2/ClickOutside';
import { BrowserWrapper } from '@app/sharedV2/tags/BrowserWrapper';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { useDomainsContext } from '@src/app/domainV2/DomainsContext';

import { Domain, EntityType } from '@types';

const NotFoundMessage = styled.div`
    padding: 8px 0;
    text-align: center;
    color: ${(props) => props.theme.colors.textTertiary};
`;

// filter out entity itself and its children
function filterResultsForMove(entity: Domain, entityUrn: string) {
    return (
        entity.urn !== entityUrn &&
        entity.__typename === 'Domain' &&
        !entity.parentDomains?.domains?.some((node) => node.urn === entityUrn)
    );
}

interface Props {
    selectedParentUrn: string;
    setSelectedParentUrn: (parent: string) => void;
    isMoving?: boolean;
}

export default function DomainParentSelect({ selectedParentUrn, setSelectedParentUrn, isMoving }: Props) {
    const { t } = useTranslation('entity.shared.entityDropdown');
    const entityRegistry = useEntityRegistry();
    const { entityData } = useDomainsContext();
    const domainUrn = entityData?.urn;

    const {
        searchResults,
        searchQuery,
        isFocusedOnInput,
        selectedParentName,
        selectParentFromBrowser,
        onSelectParent,
        handleSearch,
        clearSelectedParent,
        setIsFocusedOnInput,
        autoCompleteResultsLoading,
    } = useParentSelector({
        entityType: EntityType.Domain,
        entityData,
        selectedParentUrn,
        setSelectedParentUrn,
    });
    const domainSearchResultsFiltered =
        isMoving && domainUrn
            ? searchResults.filter((r) => filterResultsForMove(r as Domain, domainUrn))
            : searchResults;

    function selectDomain(domain: Domain) {
        selectParentFromBrowser(domain.urn, entityRegistry.getDisplayName(EntityType.Domain, domain));
    }

    const isShowingDomainNavigator = !searchQuery && isFocusedOnInput;

    // The input shows the typed search while searching, and the selected parent's name otherwise.
    const [inputValue, setInputValue] = useState(selectedParentName ?? '');
    useEffect(() => setInputValue(selectedParentName ?? ''), [selectedParentName]);

    const handleFocus = () => setIsFocusedOnInput(true);
    const handleClickOutside = () => {
        setIsFocusedOnInput(false);
        setInputValue(selectedParentName ?? '');
    };

    const handleInputSearch = (text: string) => {
        setInputValue(text);
        handleSearch(text);
    };

    const handleSelect = (urn: string) => {
        onSelectParent(urn);
        const selected = domainSearchResultsFiltered.find((result) => result.urn === urn);
        if (selected) setInputValue(entityRegistry.getDisplayName(EntityType.Domain, selected));
        handleSearch('');
        // Close the browser too, which would otherwise open now that the search text is cleared.
        setIsFocusedOnInput(false);
        (document.activeElement as HTMLElement | null)?.blur();
    };

    const handleClear = () => {
        setInputValue('');
        clearSelectedParent();
    };

    return (
        <ClickOutside onClickOutside={handleClickOutside}>
            {/* Focus bubbles from the inner input; tracked here so the domain browser opens on focus. */}
            <div onFocus={handleFocus}>
                <AutoComplete
                    style={{ width: '100%' }}
                    value={inputValue}
                    filterOption={false}
                    defaultActiveFirstOption={false}
                    onSelect={handleSelect}
                    onSearch={handleInputSearch}
                    dropdownStyle={isShowingDomainNavigator || !searchQuery ? { display: 'none' } : {}}
                    notFoundContent={<NotFoundMessage>{t('domainSelect.notFound')}</NotFoundMessage>}
                    options={domainAutocompleteOptions(
                        domainSearchResultsFiltered,
                        autoCompleteResultsLoading,
                        entityRegistry,
                    )}
                    dataTestId="parent-domain-select"
                    clickOutsideWidth="100%"
                >
                    <Input autoFocus placeholder={t('domainSelect.placeholder')} onClear={handleClear} />
                </AutoComplete>
            </div>
            <BrowserWrapper isHidden={!isShowingDomainNavigator}>
                <DomainNavigator
                    domainUrnToHide={isMoving ? domainUrn : undefined}
                    selectDomainOverride={selectDomain}
                    isCollapsed={false}
                />
            </BrowserWrapper>
        </ClickOutside>
    );
}
