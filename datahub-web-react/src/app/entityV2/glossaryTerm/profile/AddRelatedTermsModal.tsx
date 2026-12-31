import { useApolloClient } from '@apollo/client';
import { Modal, SimpleSelect, toast } from '@components';
import React, { useCallback, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { SelectOption } from '@components/components/Select/types';

import { getBuiltInOption, isIncomingOption } from '@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal.utils';
import { RelatedTermTypes, getRelatedTermTypeLabel } from '@app/entityV2/glossaryTerm/profile/RelatedTermTypes';
import refreshTermRelationships from '@app/entityV2/glossaryTerm/profile/refreshTermRelationships';
import { RelatedTermKey } from '@app/entityV2/glossaryTerm/profile/relatedTermsQuery';
import { getBuiltInRelationship } from '@app/entityV2/glossaryTerm/profile/termRelationshipGroups';
import useTermRelationshipPrivileges from '@app/entityV2/glossaryTerm/profile/useTermRelationshipPrivileges';
import { useEntityData, useRefetch } from '@app/entityV2/shared/EntityContext';
import GlossaryBrowser from '@app/glossaryV2/GlossaryBrowser/GlossaryBrowser';
import GlossaryTermPill from '@app/glossaryV2/GlossaryTermPill';
import { resolveGlossaryEntityColor, useGenerateGlossaryColorFromPalette } from '@app/glossaryV2/colorUtils';
import RelationshipTypePill from '@app/ontologyGraph/RelationshipTypePill';
import { relationshipColorIndex } from '@app/ontologyGraph/relationshipColor';
import ParentEntities from '@app/searchV2/filters/ParentEntities';
import { getParentEntities } from '@app/searchV2/filters/utils';
import useDebouncedCallback from '@app/sharedV2/hooks/useDebouncedCallback';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { useAddRelatedTermsMutation } from '@graphql/glossaryTerm.generated';
import { useGetSearchResultsLazyQuery } from '@graphql/search.generated';
import { EntityType, GlossaryTerm, SearchResult, TermRelationshipType } from '@types';

const SearchResultContainer = styled.div`
    display: flex;
    flex-direction: column;
    justify-content: center;
    font-size: 12px;
`;

const BrowserEmptyState = styled.div`
    max-height: 320px;
    overflow: auto;
`;

// The select stretches option content to the row's width; a row of its own keeps the pill its natural size.
const PillRow = styled.div`
    display: flex;
    min-width: 0;
`;

const RelationshipTypeSelectWrapper = styled.div`
    margin-bottom: 12px;
`;

type RelationshipTypeOption = SelectOption & { colorIndex: number };

interface Props {
    onClose: () => void;
    /** The relationship group the type list starts on, by its key in the term's views. */
    relationshipKey?: string;
}

type SelectedTerm = { urn: string; displayName: string; color: string };

interface TermOption extends SelectOption {
    color: string;
    entity?: SearchResult['entity'];
}

function AddRelatedTermsModal(props: Props) {
    const { onClose, relationshipKey } = props;

    const { t } = useTranslation('entity.types');
    const { t: tc } = useTranslation('common.actions');
    const [inputValue, setInputValue] = useState('');
    const [selectedUrns, setSelectedUrns] = useState<string[]>([]);
    const [selectedTerms, setSelectedTerms] = useState<SelectedTerm[]>([]);
    // The value of the option picked in the type list.
    const [pickedKey, setPickedKey] = useState<string | null>(null);
    const entityRegistry = useEntityRegistry();
    const { urn: entityDataUrn } = useEntityData();
    const client = useApolloClient();
    const refetch = useRefetch();
    const generateColor = useGenerateGlossaryColorFromPalette();
    const { canEditBuiltIn } = useTermRelationshipPrivileges();
    // Holds what was typed once typing pauses.
    const [relationshipTypeQuery, setRelationshipTypeQuery] = useState('');
    const searchRelationshipTypes = useDebouncedCallback(setRelationshipTypeQuery);
    // Opened from a relationship group, the list starts on that relationship, from this term's side.
    const initialBuiltIn = relationshipKey ? getBuiltInRelationship(relationshipKey) : undefined;
    const initialKey = initialBuiltIn?.outgoing;
    const selectedKey = pickedKey ?? initialKey ?? null;
    // A reverse relationship is stored on each term picked here, pointing back at this term.
    const isReverse = !!selectedKey && isIncomingOption(selectedKey);

    const relationshipOptions: RelationshipTypeOption[] = useMemo(() => {
        const reverseLabel = (key: RelatedTermKey) => getRelatedTermTypeLabel(RelatedTermTypes[key]);
        const options: [RelatedTermKey, string][] = [
            ['synonymsMerged', t('glossaryTerm.relationshipSynonym')],
            ['antonymsMerged', t('glossaryTerm.relationshipAntonym')],
            ['translatesTo', t('glossaryTerm.relationshipTranslatesTo')],
            ['translatedFrom', reverseLabel('translatedFrom')],
            ['hasValue', t('glossaryTerm.relationshipValidValue')],
            ['isValueOf', reverseLabel('isValueOf')],
            ['relatedTermsMerged', t('glossaryTerm.relationshipRelatedTo')],
            ['isRelatedTerms', t('glossaryTerm.relationshipInherits')],
            ['isAChildren', reverseLabel('isAChildren')],
            ['hasRelatedTerms', t('glossaryTerm.relationshipContains')],
            ['containedBy', reverseLabel('containedBy')],
        ];
        return options.map(([value, label]) => ({
            value,
            label,
            colorIndex: relationshipColorIndex(getBuiltInOption(value)?.graphType ?? value),
        }));
    }, [t]);

    const relationshipLabels: Partial<Record<TermRelationshipType, string>> = useMemo(
        () => ({
            [TermRelationshipType.SynonymOf]: t('glossaryTerm.addSynonymsTitle'),
            [TermRelationshipType.AntonymOf]: t('glossaryTerm.addAntonymsTitle'),
            [TermRelationshipType.TranslatesTo]: t('glossaryTerm.addTranslationsTitle'),
            [TermRelationshipType.HasValue]: t('glossaryTerm.addValidValuesTitle'),
            [TermRelationshipType.IsRelatedTo]: t('glossaryTerm.addRelatedTermsTitle'),
            [TermRelationshipType.IsA]: t('glossaryTerm.addInheritedTermsTitle'),
            [TermRelationshipType.HasA]: t('glossaryTerm.addContainedTermsTitle'),
        }),
        [t],
    );

    const relationshipType = (selectedKey && getBuiltInOption(selectedKey)?.relationshipType) || null;

    const [addRelatedTerms] = useAddRelatedTermsMutation();

    const showAdded = () => {
        refetch();
        refreshTermRelationships(client, entityDataUrn, selectedUrns);
    };

    function addTerms() {
        if (!relationshipType) return;
        const addTo = (urn: string, termUrns: string[]) =>
            addRelatedTerms({ variables: { input: { urn, termUrns, relationshipType } } });
        // A relationship is stored on its source: this term, or in reverse each picked term.
        const writes = isReverse
            ? selectedUrns.map((termUrn) => addTo(termUrn, [entityDataUrn]))
            : [addTo(entityDataUrn, selectedUrns)];
        Promise.allSettled(writes).then((results) => {
            const failures = results.flatMap((result, index) =>
                result.status === 'rejected' ? [{ index, reason: result.reason as Error }] : [],
            );
            if (failures.length < results.length) showAdded();
            if (!failures.length) {
                toast.success(t('glossaryTerm.addedRelatedTermsSuccess'), { duration: 2 });
                return;
            }
            toast.destroy();
            const { reason } = failures[0];
            const error = reason?.message || '';
            // A reverse write is one per picked term, so the ones that failed can be named.
            const names = failures.map(({ index }) => selectedTerms[index]?.displayName).join(', ');
            let message = t('glossaryTerm.relatedTermsAddError', { error });
            if (isReverse) message = t('glossaryTerm.reverseRelationshipAddError', { names, error });
            toast.error(message, { duration: 5 });
        });
        onClose();
    }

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
                    color: resolveGlossaryEntityColor(result.entity as GlossaryTerm, generateColor),
                    entity: result.entity,
                })),
        [termSearchData?.search?.searchResults, entityDataUrn, entityRegistry, generateColor],
    );

    const combinedOptions: TermOption[] = useMemo(() => {
        const byUrn = new Map(options.map((option) => [option.value, option]));
        selectedTerms.forEach((term) => {
            if (!byUrn.has(term.urn)) {
                byUrn.set(term.urn, { value: term.urn, label: term.displayName, color: term.color });
            }
        });
        return Array.from(byUrn.values());
    }, [options, selectedTerms]);

    const onUpdate = useCallback(
        (urns: string[]) => {
            setSelectedUrns(urns);
            setSelectedTerms((prev) => {
                const prevByUrn = new Map(prev.map((term) => [term.urn, term]));
                return urns.flatMap((urn) => {
                    const existing = prevByUrn.get(urn);
                    if (existing) return [existing];
                    const fromOptions = combinedOptions.find((option) => option.value === urn);
                    if (!fromOptions) return [];
                    return [
                        {
                            urn,
                            displayName: fromOptions.label || urn,
                            color: fromOptions.color,
                        },
                    ];
                });
            });
        },
        [combinedOptions],
    );

    function selectTermFromBrowser(urn: string, displayName: string, color: string) {
        if (selectedUrns.includes(urn)) {
            setSelectedUrns((prev) => prev.filter((selected) => selected !== urn));
            setSelectedTerms((prev) => prev.filter((term) => term.urn !== urn));
            return;
        }
        setSelectedUrns((prev) => [...prev, urn]);
        setSelectedTerms((prev) => [...prev, { urn, displayName, color }]);
    }

    const renderOption = useCallback(
        (option: TermOption) => (
            <SearchResultContainer>
                {option.entity && <ParentEntities parentEntities={getParentEntities(option.entity) || []} />}
                <GlossaryTermPill name={option.label} color={option.color} variant="borderless" />
            </SearchResultContainer>
        ),
        [],
    );

    const renderSelectedValue = useCallback(
        (option: TermOption) => <GlossaryTermPill key={option.value} name={option.label} color={option.color} />,
        [],
    );

    const isShowingGlossaryBrowser = !inputValue;

    let namedLabel: string | undefined;
    if (isReverse && selectedKey) {
        namedLabel = getRelatedTermTypeLabel(RelatedTermTypes[selectedKey as RelatedTermKey]);
    }
    let modalTitle = t('glossaryTerm.addRelatedTermsTitle');
    if (namedLabel) modalTitle = t('glossaryTerm.addSpRelationship', { name: namedLabel });
    else if (relationshipType) modalTitle = relationshipLabels[relationshipType] ?? modalTitle;

    const query = relationshipTypeQuery.trim().toLowerCase();
    // The reverse directions would double the list, so they are offered only once something is typed.
    const allOptions: RelationshipTypeOption[] = (canEditBuiltIn ? relationshipOptions : []).filter(
        (option) => option.label.toLowerCase().includes(query) && (!!query || !isIncomingOption(option.value)),
    );
    // The picked relationship can drop out of the options as the search changes; it still shows as picked.
    const selectedOptions = [...allOptions, ...relationshipOptions];

    // Relationship types show as the pills they are drawn with everywhere else.
    const renderRelationshipTypeOption = (option: RelationshipTypeOption) => (
        <PillRow>
            <RelationshipTypePill label={option.label} size="sm" colorIndex={option.colorIndex} />
        </PillRow>
    );

    return (
        <Modal
            title={modalTitle}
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
                    disabled: !selectedUrns.length || !relationshipType,
                    buttonDataTestId: 'submit-button',
                },
            ]}
        >
            <RelationshipTypeSelectWrapper>
                <SimpleSelect
                    placeholder={t('glossaryTerm.selectRelationshipTypePlaceholder')}
                    values={selectedKey ? [selectedKey] : []}
                    onUpdate={(values) => {
                        if (values[0]) setPickedKey(values[0]);
                    }}
                    options={allOptions}
                    combinedSelectedAndSearchOptions={selectedOptions}
                    showSearch
                    autoFocusSearch
                    filterResultsByQuery={false}
                    onSearchChange={searchRelationshipTypes}
                    renderCustomOptionText={renderRelationshipTypeOption}
                    renderCustomSelectedValue={renderRelationshipTypeOption}
                    selectLabelProps={{ variant: 'custom' }}
                    width="full"
                />
            </RelationshipTypeSelectWrapper>
            <SimpleSelect
                showSearch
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
                                selectedUrns={selectedUrns}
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
