import * as QueryString from 'query-string';
import { describe, expect, it, vi } from 'vitest';

import { navigateToSearchUrl } from '@app/searchV2/utils/navigateToSearchUrl';

const TEMPLATE = 'urn:li:searchTemplate:override';

const historyAt = (pathname: string, search: string) => ({ location: { pathname, search }, push: vi.fn() }) as any;

const pushedParams = (history: { push: ReturnType<typeof vi.fn> }) =>
    QueryString.parse(history.push.mock.calls[0][0].search);

describe('navigateToSearchUrl search template override', () => {
    it('keeps the override across a navigation on the search page', () => {
        const history = historyAt('/search', `?query=a&searchTemplate=${encodeURIComponent(TEMPLATE)}`);

        navigateToSearchUrl({ query: 'b', page: 2, history });

        expect(pushedParams(history).searchTemplate).toBe(TEMPLATE);
    });

    it('does not carry a parameter from another page', () => {
        const history = historyAt('/dataset/x', `?searchTemplate=${encodeURIComponent(TEMPLATE)}`);

        navigateToSearchUrl({ query: 'b', history });

        expect(pushedParams(history).searchTemplate).toBeUndefined();
    });

    it('adds nothing when the search page has no override', () => {
        const history = historyAt('/search', '?query=a');

        navigateToSearchUrl({ query: 'b', history });

        expect(pushedParams(history).searchTemplate).toBeUndefined();
    });
});
