import { MAX_COUNT_VAL } from '@app/searchV2/utils/constants';
import { DownloadSearchResultsInput } from '@app/searchV2/utils/types';

// we can't ask for more than the max (10,000) so calculate count to ask for up to but no more than the max
export function getSearchCount(start: number, numResultsPerPage: number) {
    let count = numResultsPerPage;
    if (start + numResultsPerPage > MAX_COUNT_VAL) {
        count = MAX_COUNT_VAL - start;
    }
    return count;
}

/**
 * Adds the search template override to a download request, so an export matches the results shown.
 * The download modal sends no search flags of its own; any it does send are kept.
 */
export function withSearchTemplate(
    input: DownloadSearchResultsInput,
    searchTemplate: string | undefined,
): DownloadSearchResultsInput {
    if (!searchTemplate) return input;
    return { ...input, searchFlags: { ...input.searchFlags, searchTemplate } };
}
