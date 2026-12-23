import { describe, expect, it } from 'vitest';

import { collectSuggestionUrns } from '@app/searchV2/searchAnalytics.utils';

import { EntityType } from '@types';

const DATASET_URN = 'urn:li:dataset:(urn:li:dataPlatform:hive,one,PROD)';
const CHART_URN = 'urn:li:chart:(urn:li:dashboardTool:looker,two)';

describe('collectSuggestionUrns', () => {
    it('keeps entity options in display order and skips query options that look like urns', () => {
        const options = [
            { value: 'urn:li:dataset:typed-earlier', type: 'recommendation' },
            { value: 'EXACT__customers', type: 'exact_query' },
            { options: [{ value: DATASET_URN, type: EntityType.Dataset }] },
            { options: [{ value: CHART_URN, type: EntityType.Chart }] },
        ];

        expect(collectSuggestionUrns(options)).toEqual([DATASET_URN, CHART_URN]);
    });
});
