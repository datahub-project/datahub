import { OverflowText, Pill, SimpleSelect, Text, zIndices } from '@components';
import React, { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useDebounce } from 'react-use';
import styled from 'styled-components';

import {
    SearchTemplateOption,
    buildSearchTemplateOptions,
    selectedTemplateType,
} from '@app/entityV2/view/builder/SearchTemplateSelect.utils';

import { useGetSearchTemplateQuery, useListSearchTemplatesQuery } from '@graphql/searchTemplate.generated';
import { DataHubViewType, SearchTemplateType } from '@types';

const SEARCH_DEBOUNCE_MS = 300;
const PAGE_SIZE = 50;
// System template descriptions run long, so cap them to keep the dropdown inside the View builder
// modal; the full text is in a tooltip
const DESCRIPTION_MAX_WIDTH = 520;
// The tooltip opens over the open dropdown, so it needs a higher z-index, and it shows the whole
// description rather than the tooltip's default 5 lines. A constant keeps OverflowText memoized.
const DESCRIPTION_TOOLTIP_PROPS = {
    zIndex: zIndices.popover,
    maxLines: 0,
    overlayInnerStyle: { maxWidth: 480 },
};

const OptionContent = styled.div`
    display: flex;
    flex-direction: column;
    min-width: 0;
`;

const OptionLabel = styled.span`
    display: flex;
    align-items: center;
    gap: 8px;
`;

const Description = styled(OverflowText)`
    max-width: ${DESCRIPTION_MAX_WIDTH}px;
    margin-top: 2px;
    white-space: nowrap;
    font-size: 12px;
    line-height: normal;
    color: ${(props) => props.theme.colors.textSecondary};
`;

const EmptyState = styled(Text)`
    padding: 8px 12px;
`;

type Props = {
    value: string | undefined;
    viewType: DataHubViewType;
    onChange: (searchTemplateUrn: string | undefined) => void;
    label?: string;
    isDisabled?: boolean;
};

/**
 * Picks the search template a View names. Lists, by name or description, the templates a View of
 * this type may name, and also accepts a typed full urn. The server still decides on save.
 */
export default function SearchTemplateSelect({ value, viewType, onChange, label, isDisabled = false }: Props) {
    const { t } = useTranslation('entity.views');
    const [searchText, setSearchText] = useState('');
    const [query, setQuery] = useState('');
    useDebounce(() => setQuery(searchText.trim()), SEARCH_DEBOUNCE_MS, [searchText]);

    const { data: listData, loading: listLoading } = useListSearchTemplatesQuery({
        variables: { input: { start: 0, count: PAGE_SIZE, query: query || undefined, viewType } },
        fetchPolicy: 'cache-first',
    });
    const listed = useMemo(() => listData?.listSearchTemplates?.searchTemplates ?? [], [listData]);
    const selectedIsListed = !!value && listed.some((template) => template.urn === value);

    // The saved template may be outside the listed page or filtered out by the search
    const { data: selectedData, loading: selectedLoading } = useGetSearchTemplateQuery({
        variables: { urn: value ?? '' },
        skip: !value || listLoading || selectedIsListed,
        fetchPolicy: 'cache-first',
    });

    const options = useMemo(
        () =>
            buildSearchTemplateOptions({
                listed,
                value: listLoading || selectedLoading ? undefined : value,
                selected: selectedData?.searchTemplate,
                searchText,
                typedUrnLabel: (urn) => t('searchTemplateSelect.useUrn', { urn }),
            }),
        [listed, value, listLoading, selectedLoading, selectedData, searchText, t],
    );

    // A global View may not name a personal template, so switching a new View to global drops it
    const selectedType = selectedTemplateType(options, value);
    useEffect(() => {
        if (viewType === DataHubViewType.Global && selectedType === SearchTemplateType.Personal) {
            onChange(undefined);
        }
    }, [viewType, selectedType, onChange]);

    const renderOption = (option: SearchTemplateOption) => (
        <OptionContent>
            <OptionLabel>
                {option.label}
                {option.system && (
                    <Pill label={t('searchTemplateSelect.system')} size="sm" color="gray" clickable={false} />
                )}
                {!option.system && option.templateType === SearchTemplateType.Personal && (
                    <Pill label={t('searchTemplateSelect.personal')} size="sm" color="blue" clickable={false} />
                )}
            </OptionLabel>
            {option.templateDescription && (
                <Description text={option.templateDescription} tooltipProps={DESCRIPTION_TOOLTIP_PROPS} />
            )}
        </OptionContent>
    );

    return (
        <SimpleSelect<SearchTemplateOption>
            options={options}
            label={label}
            values={value ? [value] : []}
            placeholder={t('viewForm.searchTemplatePlaceholder')}
            onUpdate={(values) => onChange(values?.[0] || undefined)}
            onClear={() => onChange(undefined)}
            showClear={!!value}
            showSearch
            filterResultsByQuery={false}
            onSearchChange={setSearchText}
            renderCustomOptionText={renderOption}
            isLoading={listLoading}
            emptyState={<EmptyState color="gray">{t('searchTemplateSelect.empty')}</EmptyState>}
            isDisabled={isDisabled}
            width="full"
            position="start"
            dataTestId="view-search-template-select"
        />
    );
}
