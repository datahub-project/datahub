import { render } from '@testing-library/react';
import React from 'react';
import { describe, expect, it } from 'vitest';

import { useFilterRendererRegistry } from '@app/search/filters/render/useFilterRenderer';
import { FilterScenarioType } from '@app/searchV2/filters/render/types';
import { HAS_LOGICAL_PARENT_FILTER_NAME } from '@app/searchV2/utils/constants';
import { AppConfigWithoutPolicyPrivileges } from '@src/appConfigContext';

describe('the legacy search filter renderers', () => {
    // The server returns this facet on every search. Without a renderer here, legacy search would list
    // it as a plain facet even while the flag that hides it is off.
    it('show nothing for the logical model facet while its flag is off', () => {
        const registry = useFilterRendererRegistry();
        expect(registry.hasRenderer(HAS_LOGICAL_PARENT_FILTER_NAME)).toBe(true);

        const { container } = render(
            <>
                {registry.render(HAS_LOGICAL_PARENT_FILTER_NAME, {
                    scenario: FilterScenarioType.SEARCH_V1,
                    filter: {
                        field: HAS_LOGICAL_PARENT_FILTER_NAME,
                        aggregations: [{ value: 'true', count: 3 }],
                    },
                    activeFilters: [],
                    onChangeFilters: () => {},
                    config: { featureFlags: { showLogicalModelFilter: false } } as AppConfigWithoutPolicyPrivileges,
                })}
            </>,
        );
        expect(container).toBeEmptyDOMElement();
    });
});
