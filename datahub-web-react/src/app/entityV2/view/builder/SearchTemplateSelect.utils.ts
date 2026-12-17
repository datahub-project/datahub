import { SelectOption } from '@components/components/Select/types';

import { isValidSearchTemplateInput } from '@app/entityV2/view/utils';

import { SearchTemplateFieldsFragment } from '@graphql/searchTemplate.generated';
import { SearchTemplateType } from '@types';

/**
 * The description is kept off `SelectOption.description`, which the select renders itself with no
 * way to see a truncated value; the picker renders it with a tooltip instead.
 */
export type SearchTemplateOption = SelectOption & {
    templateDescription?: string;
    templateType?: SearchTemplateType;
    system?: boolean;
};

export function toSearchTemplateOption(template: SearchTemplateFieldsFragment): SearchTemplateOption {
    return {
        value: template.urn,
        label: template.name,
        templateDescription: template.description ?? undefined,
        templateType: template.type,
        system: template.system,
    };
}

type BuildOptionsArgs = {
    listed: SearchTemplateFieldsFragment[];
    value: string | undefined;
    selected: SearchTemplateFieldsFragment | null | undefined;
    searchText: string;
    typedUrnLabel: (urn: string) => string;
};

/**
 * The options the picker shows: the saved template first when the listed page does not hold it
 * (by name when it can be read, by urn otherwise, so a stored value is never hidden), then the
 * listed templates, then a typed full urn that is not listed, so a template can be named directly.
 */
export function buildSearchTemplateOptions({
    listed,
    value,
    selected,
    searchText,
    typedUrnLabel,
}: BuildOptionsArgs): SearchTemplateOption[] {
    const options = listed.map(toSearchTemplateOption);
    const listedUrns = new Set(options.map((option) => option.value));

    if (value && !listedUrns.has(value)) {
        options.unshift(selected ? toSearchTemplateOption(selected) : { value, label: value });
        listedUrns.add(value);
    }

    const typedUrn = searchText.trim();
    if (typedUrn && isValidSearchTemplateInput(typedUrn) && !listedUrns.has(typedUrn)) {
        options.push({ value: typedUrn, label: typedUrnLabel(typedUrn) });
    }
    return options;
}

/** The type of the selected template, when the picker knows it. */
export function selectedTemplateType(
    options: SearchTemplateOption[],
    value: string | undefined,
): SearchTemplateType | undefined {
    if (!value) return undefined;
    return options.find((option) => option.value === value)?.templateType;
}
