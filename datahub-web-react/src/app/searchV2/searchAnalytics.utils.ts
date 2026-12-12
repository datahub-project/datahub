type SuggestionOption = {
    value?: string;
    options?: Array<{ value?: string }>;
};

/** Entity URNs from a dropdown option tree, in display order. Query shortcuts are not URNs. */
export function collectSuggestionUrns(options: SuggestionOption[]): string[] {
    const urns: string[] = [];
    options.forEach((option) => {
        const entries = option.options ?? [option];
        entries.forEach((entry) => {
            if (entry.value?.startsWith('urn:li:')) {
                urns.push(entry.value);
            }
        });
    });
    return urns;
}
