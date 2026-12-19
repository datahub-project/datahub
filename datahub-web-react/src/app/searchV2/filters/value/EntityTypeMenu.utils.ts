import { FilterValueOption } from '@app/searchV2/filters/types';
import { filterOptionsWithSearch } from '@app/searchV2/filters/utils';
import { FILTER_DELIMITER } from '@app/searchV2/utils/constants';

export type EntityTypeMenuOption = {
    option: FilterValueOption;
    subTypeOptions?: FilterValueOption[];
};

type Args = {
    allOptions: FilterValueOption[];
    aggOptions: FilterValueOption[];
    matchingOptions: FilterValueOption[];
    searchQuery?: string;
    includeSubTypes: boolean;
};

function getSubTypeOptions(parent: FilterValueOption, aggOptions: FilterValueOption[]): FilterValueOption[] {
    return aggOptions.filter((aggOption) => aggOption.value.startsWith(`${parent.value}${FILTER_DELIMITER}`));
}

function subTypeMatches(searchQuery: string, subTypeOption: FilterValueOption): boolean {
    // Matches the stored value, not the label. This works while getEntityTypeFilterValueDisplayName only changes case and spacing.
    const subType = subTypeOption.value.split(FILTER_DELIMITER)[1] ?? '';
    return filterOptionsWithSearch(searchQuery, subType);
}

/**
 * Entity types to show in the Type menu, each with its subtypes. While searching, an entity type is
 * kept with all its subtypes if its own name matches, or with only the matching subtypes if just
 * those match.
 */
export function getEntityTypeMenuOptions({
    allOptions,
    aggOptions,
    matchingOptions,
    searchQuery,
    includeSubTypes,
}: Args): EntityTypeMenuOption[] {
    const matchingValues = new Set(matchingOptions.map((option) => option.value));
    return allOptions
        .filter((option) => !option.value.includes(FILTER_DELIMITER))
        .flatMap((option) => {
            const subTypeOptions = includeSubTypes ? getSubTypeOptions(option, aggOptions) : undefined;
            if (!searchQuery || matchingValues.has(option.value)) {
                return [{ option, subTypeOptions }];
            }
            const matchingSubTypes = (subTypeOptions ?? []).filter((subTypeOption) =>
                subTypeMatches(searchQuery, subTypeOption),
            );
            return matchingSubTypes.length ? [{ option, subTypeOptions: matchingSubTypes }] : [];
        });
}
