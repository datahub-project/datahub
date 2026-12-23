import { isEntityType } from '@app/entityV2/shared/utils';

type SuggestionOption = {
    value?: string;
    type?: string;
    options?: Array<{ value?: string; type?: string }>;
};

/**
 * Entity suggestion URNs from a dropdown option tree, in display order. Entity options carry their
 * entity type; recent queries and query shortcuts do not, even when their text looks like a URN.
 */
export function collectSuggestionUrns(options: SuggestionOption[]): string[] {
    const urns: string[] = [];
    options.forEach((option) => {
        const entries = option.options ?? [option];
        entries.forEach((entry) => {
            if (entry.value && isEntityType(entry.type)) {
                urns.push(entry.value);
            }
        });
    });
    return urns;
}
