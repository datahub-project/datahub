import { describe, expect, it } from 'vitest';

import {
    buildSearchTemplateOptions,
    selectedTemplateType,
} from '@app/entityV2/view/builder/SearchTemplateSelect.utils';

import { SearchTemplateType } from '@types';

const template = (urn: string, name: string, type = SearchTemplateType.Global, system = false) => ({
    __typename: 'SearchTemplate' as const,
    urn,
    name,
    description: `${name} description`,
    type,
    system,
});

const LISTED = [template('urn:li:searchTemplate:a', 'A'), template('urn:li:searchTemplate:fulltext', 'Fulltext')];
const typedUrnLabel = (urn: string) => `Use ${urn}`;

describe('buildSearchTemplateOptions', () => {
    it('lists templates by name with their descriptions', () => {
        const options = buildSearchTemplateOptions({
            listed: LISTED,
            value: undefined,
            selected: undefined,
            searchText: '',
            typedUrnLabel,
        });

        expect(options.map((option) => option.label)).toEqual(['A', 'Fulltext']);
        expect(options[0].templateDescription).toBe('A description');
        // Kept off SelectOption.description, which the select would render without a tooltip
        expect(options[0].description).toBeUndefined();
    });

    it('puts a saved template that is not listed first, by name or by urn when it cannot be read', () => {
        const saved = template('urn:li:searchTemplate:saved', 'Saved', SearchTemplateType.Personal);
        const named = buildSearchTemplateOptions({
            listed: LISTED,
            value: saved.urn,
            selected: saved,
            searchText: '',
            typedUrnLabel,
        });
        const unreadable = buildSearchTemplateOptions({
            listed: LISTED,
            value: saved.urn,
            selected: null,
            searchText: '',
            typedUrnLabel,
        });

        expect(named[0]).toMatchObject({ value: saved.urn, label: 'Saved', templateType: SearchTemplateType.Personal });
        expect(unreadable[0]).toMatchObject({ value: saved.urn, label: saved.urn });
    });

    it('offers a typed full urn that is not listed', () => {
        const options = buildSearchTemplateOptions({
            listed: LISTED,
            value: undefined,
            selected: undefined,
            searchText: ' urn:li:searchTemplate:other ',
            typedUrnLabel,
        });

        expect(options.at(-1)).toEqual({
            value: 'urn:li:searchTemplate:other',
            label: 'Use urn:li:searchTemplate:other',
        });
    });

    it('does not offer a partial urn, another entity type, or a listed urn again', () => {
        const offered = (searchText: string) =>
            buildSearchTemplateOptions({
                listed: LISTED,
                value: undefined,
                selected: undefined,
                searchText,
                typedUrnLabel,
            }).length;

        expect(offered('urn:li:searchTemplate:')).toBe(2);
        expect(offered('urn:li:dataHubView:a')).toBe(2);
        expect(offered('urn:li:searchTemplate:a')).toBe(2);
    });
});

describe('selectedTemplateType', () => {
    it('reports the type of the selected option when known', () => {
        const options = buildSearchTemplateOptions({
            listed: [template('urn:li:searchTemplate:p', 'P', SearchTemplateType.Personal)],
            value: 'urn:li:searchTemplate:p',
            selected: undefined,
            searchText: '',
            typedUrnLabel,
        });

        expect(selectedTemplateType(options, 'urn:li:searchTemplate:p')).toBe(SearchTemplateType.Personal);
        expect(selectedTemplateType(options, undefined)).toBeUndefined();
    });
});
