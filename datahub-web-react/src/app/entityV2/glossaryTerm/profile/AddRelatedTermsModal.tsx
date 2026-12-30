import { Modal, SimpleSelect, toast } from '@components';
import React, { useCallback, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { SelectOption } from '@components/components/Select/types';

import {
    ADDABLE_RELATIONSHIP_KEYS,
    buildAddRelatedTermsInputs,
} from '@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal.utils';
import { RelatedTermTypes, getRelatedTermTypeLabel } from '@app/entityV2/glossaryTerm/profile/RelatedTermTypes';
import { RelatedTermKey } from '@app/entityV2/glossaryTerm/profile/relatedTermsQuery';
import useRefreshTermRelationships from '@app/entityV2/glossaryTerm/profile/useRefreshTermRelationships';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import GlossaryBrowser from '@app/glossaryV2/GlossaryBrowser/GlossaryBrowser';
import GlossaryTermPill from '@app/glossaryV2/GlossaryTermPill';
import { useGenerateGlossaryColorFromPalette } from '@app/glossaryV2/colorUtils';
import ParentEntities from '@app/searchV2/filters/ParentEntities';
import { getParentEntities } from '@app/searchV2/filters/utils';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useAddRelatedTermsMutation } from '@graphql/glossaryTerm.generated';
import { useGetSearchResultsLazyQuery } from '@graphql/search.generated';
import { EntityType, SearchResult } from '@types';

const SearchResultContainer = styled.div`
    display: flex;
    flex-direction: column;
    justify-content: center;
    font-size: 12px;
`;

const RelationshipField = styled.div`
    margin-bottom: 12px;
`;

const BrowserEmptyState = styled.div`
    max-height: 320px;
    overflow: auto;
`;

interface Props {
    onClose: () => void;
    /** The relationship the picker opens on; the viewer can pick another. */
    initialRelationship?: RelatedTermKey;
}

interface TermOption extends SelectOption {
    entity?: SearchResult['entity'];
}

function AddRelatedTermsModal(props: Props) {
    const { onClose, initialRelationship } = props;

    const { t } = useTranslation('entity.types');
    const { t: tc } = useTranslation('common.actions');
    const [inputValue, setInputValue] = useState('');
    const [selectedUrns, setSelectedUrns] = useState<string[]>([]);
    const [selectedTerms, setSelectedTerms] = useState<{ urn: string; displayName: string }[]>([]);
    const entityRegistry = useEntityRegistry();
    const { urn: entityDataUrn } = useEntityData();
    const refresh = useRefreshTermRelationships();
    const [relationshipKey, setRelationshipKey] = useState<RelatedTermKey>(
        initialRelationship && ADDABLE_RELATIONSHIP_KEYS.includes(initialRelationship)
            ? initialRelationship
            : ADDABLE_RELATIONSHIP_KEYS[0],
    );
    const generateTermColor = useGenerateGlossaryColorFromPalette();

    const [AddRelatedTerms] = useAddRelatedTermsMutation();

    function addTerms() {
        const inputs = buildAddRelatedTermsInputs(entityDataUrn, selectedUrns, relationshipKey);
        Promise.all(inputs.map((input) => AddRelatedTerms({ variables: { input } })))
            .then(() => {
                toast.success(t('glossaryTerm.addedRelatedTermsSuccess'), { duration: 2 });
                refresh();
            })
            .catch((e) => {
                toast.destroy();
                toast.error(t('glossaryTerm.moveError', { error: e.message || '' }), { duration: 3 });
            });
        onClose();
    }

    const relationshipOptions = useMemo(
        () =>
            ADDABLE_RELATIONSHIP_KEYS.map((key) => ({
                value: key,
                label: getRelatedTermTypeLabel(RelatedTermTypes[key]),
            })),
        [],
    );

    const [termSearch, { data: termSearchData, loading: isSearching }] = useGetSearchResultsLazyQuery();

    const handleSearch = (text: string) => {
        const trimmed = text.trim();
        setInputValue(trimmed);
        if (trimmed.length > 0) {
            termSearch({
                variables: {
                    input: {
                        type: EntityType.GlossaryTerm,
                        query: trimmed,
                        start: 0,
                        count: 20,
                    },
                },
            });
        }
    };

    const options: TermOption[] = useMemo(
        () =>
            (termSearchData?.search?.searchResults || [])
                .filter((result) => result?.entity?.urn !== entityDataUrn)
                .map((result: SearchResult) => ({
                    value: result.entity.urn,
                    label: entityRegistry.getDisplayName(result.entity.type, result.entity),
                    entity: result.entity,
                })),
        [termSearchData?.search?.searchResults, entityDataUrn, entityRegistry],
    );

    const combinedOptions: TermOption[] = useMemo(() => {
        const byUrn = new Map(options.map((option) => [option.value, option]));
        selectedTerms.forEach((term) => {
            if (!byUrn.has(term.urn)) {
                byUrn.set(term.urn, { value: term.urn, label: term.displayName });
            }
        });
        return Array.from(byUrn.values());
    }, [options, selectedTerms]);

    const onUpdate = useCallback(
        (urns: string[]) => {
            setSelectedUrns(urns);
            setSelectedTerms((prev) => {
                const prevByUrn = new Map(prev.map((term) => [term.urn, term]));
                return urns.map((urn) => {
                    const existing = prevByUrn.get(urn);
                    if (existing) return existing;
                    const fromOptions = combinedOptions.find((option) => option.value === urn);
                    return {
                        urn,
                        displayName: fromOptions?.label || urn,
                    };
                });
            });
        },
        [combinedOptions],
    );

    function selectTermFromBrowser(urn: string, displayName: string) {
        if (selectedUrns.includes(urn)) return;
        setSelectedUrns((prev) => [...prev, urn]);
        setSelectedTerms((prev) => [...prev, { urn, displayName }]);
    }

    const renderOption = useCallback(
        (option: TermOption) => (
            <SearchResultContainer>
                {option.entity && <ParentEntities parentEntities={getParentEntities(option.entity) || []} />}
                <GlossaryTermPill name={option.label} color={generateTermColor(option.value)} variant="borderless" />
            </SearchResultContainer>
        ),
        [generateTermColor],
    );

    const renderSelectedValue = useCallback(
        (option: TermOption) => (
            <GlossaryTermPill
                key={option.value}
                name={option.label}
                color={generateTermColor(option.value)}
                variant="borderless"
            />
        ),
        [generateTermColor],
    );

    const isShowingGlossaryBrowser = !inputValue;

    return (
        <Modal
            title={t('glossaryTerm.addRelatedTermsTitle')}
            open
            onCancel={onClose}
            buttons={[
                {
                    text: tc('cancel'),
                    variant: 'text',
                    onClick: onClose,
                },
                {
                    text: tc('add'),
                    onClick: addTerms,
                    variant: 'filled',
                    disabled: !selectedUrns.length,
                    buttonDataTestId: 'submit-button',
                },
            ]}
        >
            <RelationshipField>
                <SimpleSelect
                    label={t('glossaryTerm.relationshipLabel')}
                    options={relationshipOptions}
                    values={[relationshipKey]}
                    onUpdate={(values) => values[0] && setRelationshipKey(values[0] as RelatedTermKey)}
                    showClear={false}
                    width="full"
                    dataTestId="related-terms-relationship-select"
                />
            </RelationshipField>
            <SimpleSelect
                showSearch
                defaultOpen
                isMultiSelect
                filterResultsByQuery={false}
                isLoading={Boolean(inputValue) && isSearching}
                placeholder={t('glossaryTerm.searchForTermsPlaceholder')}
                values={selectedUrns}
                onUpdate={onUpdate}
                onSearchChange={handleSearch}
                onClear={() => {
                    setInputValue('');
                    setSelectedUrns([]);
                    setSelectedTerms([]);
                }}
                options={isShowingGlossaryBrowser ? [] : options}
                combinedSelectedAndSearchOptions={combinedOptions}
                width="full"
                showClear
                ignoreMaxHeight={isShowingGlossaryBrowser}
                dataTestId="related-terms-select"
                selectLabelProps={{ variant: 'custom' }}
                renderCustomOptionText={renderOption}
                renderCustomSelectedValue={renderSelectedValue}
                emptyState={
                    isShowingGlossaryBrowser ? (
                        <BrowserEmptyState>
                            <GlossaryBrowser
                                isSelecting
                                selectTerm={selectTermFromBrowser}
                                termUrnToHide={entityDataUrn}
                            />
                        </BrowserEmptyState>
                    ) : undefined
                }
            />
        </Modal>
    );
}

export default AddRelatedTermsModal;
