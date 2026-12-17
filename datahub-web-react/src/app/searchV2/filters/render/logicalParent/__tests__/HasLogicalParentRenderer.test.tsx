import { HasLogicalParentRenderer } from '@app/searchV2/filters/render/logicalParent/HasLogicalParentRenderer';
import { FilterRenderProps, FilterScenarioType } from '@app/searchV2/filters/render/types';
import { HAS_LOGICAL_PARENT_FILTER_NAME } from '@app/searchV2/utils/constants';
import { AppConfigWithoutPolicyPrivileges, DEFAULT_APP_CONFIG } from '@src/appConfigContext';

function configWithFlag(showLogicalModelFilter: boolean): AppConfigWithoutPolicyPrivileges {
    return {
        ...DEFAULT_APP_CONFIG,
        featureFlags: { ...DEFAULT_APP_CONFIG.featureFlags, showLogicalModelFilter },
    };
}

function propsWith(config: AppConfigWithoutPolicyPrivileges): FilterRenderProps {
    return {
        scenario: FilterScenarioType.SEARCH_V2_PRIMARY,
        filter: { field: HAS_LOGICAL_PARENT_FILTER_NAME, aggregations: [{ value: 'true', count: 3 }] },
        activeFilters: [],
        config,
        onChangeFilters: vi.fn(),
    };
}

describe('HasLogicalParentRenderer', () => {
    const renderer = new HasLogicalParentRenderer();

    it('handles the hasLogicalParent facet', () => {
        expect(renderer.field).toBe(HAS_LOGICAL_PARENT_FILTER_NAME);
    });

    it('is offered only when the feature flag is on', () => {
        expect(renderer.canBeRendered(configWithFlag(false))).toBe(false);
        expect(renderer.canBeRendered(configWithFlag(true))).toBe(true);
        expect(renderer.canBeRendered(undefined)).toBe(false);
    });

    it('renders the filter only when the feature flag is on', () => {
        const hidden = renderer.render(propsWith(configWithFlag(false)));
        const shown = renderer.render(propsWith(configWithFlag(true)));
        expect(hidden.props.children).toBeUndefined();
        expect(shown.props.filter.field).toBe(HAS_LOGICAL_PARENT_FILTER_NAME);
    });
});
