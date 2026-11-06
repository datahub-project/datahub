import { SimpleSelect } from '@components';
import React, { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import EntityIcon from '@app/entityV2/shared/components/styled/EntityIcon';
import SelectedEntity from '@app/entityV2/shared/entityForm/prompts/StructuredPropertyPrompt/UrnInput/SelectedEntity';
import useUrnInput from '@app/entityV2/shared/entityForm/prompts/StructuredPropertyPrompt/UrnInput/useUrnInput';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Entity, StructuredPropertyEntity } from '@types';

const EntitySelectWrapper = styled.div`
    width: 75%;
    min-width: 400px;
    max-width: 600px;
`;

type EntityOption = {
    value: string;
    label: string;
    icon: React.ReactNode;
    entity: Entity;
};

interface Props {
    structuredProperty: StructuredPropertyEntity;
    selectedValues: any[];
    updateSelectedValues: (values: string[] | number[]) => void;
}

export default function UrnInput({ structuredProperty, selectedValues, updateSelectedValues }: Props) {
    const { t } = useTranslation('entity.form');
    const entityRegistry = useEntityRegistry();
    const { onSelectValue, onDeselectValue, handleSearch, selectedEntities, searchResults, loading, entityTypeNames } =
        useUrnInput({ structuredProperty, selectedValues, updateSelectedValues });

    const placeholder = entityTypeNames
        ? t('searchForPlaceholder', { entityTypes: entityTypeNames.join(', ') })
        : t('searchForEntitiesPlaceholder');

    const toOption = (entity: Entity): EntityOption => ({
        value: entity.urn,
        label: entityRegistry.getDisplayName(entity.type, entity),
        icon: <EntityIcon entity={entity} />,
        entity,
    });

    const searchOptions = searchResults.map(toOption);
    const selectedUrns = useMemo(() => selectedEntities.map((entity) => entity.urn), [selectedEntities]);
    // Selected entities may not be in the current search results; include them so their chips keep a label.
    const combinedOptions = [
        ...selectedEntities.filter(Boolean).map(toOption),
        ...searchOptions.filter((option) => !selectedUrns.includes(option.value)),
    ];

    // The select reports the full selection; apply the one value that was added or removed.
    const onUpdate = (newValues: string[]) => {
        const added = newValues.find((value) => !selectedUrns.includes(value));
        const removed = selectedUrns.find((value) => !newValues.includes(value));
        if (added) onSelectValue(added);
        else if (removed) onDeselectValue(removed);
    };

    return (
        <EntitySelectWrapper>
            <SimpleSelect<EntityOption>
                isMultiSelect
                showSearch
                showClear={false}
                filterResultsByQuery={false}
                placeholder={placeholder}
                values={selectedUrns}
                onUpdate={onUpdate}
                onSearchChange={(value) => handleSearch(value.trim())}
                options={searchOptions}
                combinedSelectedAndSearchOptions={combinedOptions}
                renderCustomOptionText={(option) => <SelectedEntity entity={option.entity} />}
                isLoading={loading}
                width="full"
            />
        </EntitySelectWrapper>
    );
}
