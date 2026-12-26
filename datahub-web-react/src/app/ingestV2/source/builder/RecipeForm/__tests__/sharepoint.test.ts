import get from 'lodash/get';
import { describe, expect, it } from 'vitest';

import {
    SHAREPOINT_HOSTNAME,
    SHAREPOINT_MODE,
    SHAREPOINT_SITE_ALLOW,
    SHAREPOINT_SITE_DENY,
    SHAREPOINT_SITE_PATHS,
} from '@app/ingestV2/source/builder/RecipeForm/sharepoint';

describe('sharepoint recipe form', () => {
    it('offers exactly the modes the connector config accepts', () => {
        const values = (SHAREPOINT_MODE.options ?? []).map((option) => option.value);
        expect(values).toEqual(['data_lake', 'document', 'both']);
    });

    it('resolves labels from the locale files rather than showing raw keys', () => {
        expect(SHAREPOINT_HOSTNAME.label).toBe('SharePoint Hostname');
        expect(SHAREPOINT_MODE.options?.[0]?.label).toBe('Data Lake');
    });

    it('writes site filters under site.site_pattern, where the connector reads them', () => {
        const allowed = SHAREPOINT_SITE_ALLOW.setValueOnRecipeOverride?.({}, ['/sites/Engineering']);
        const denied = SHAREPOINT_SITE_DENY.setValueOnRecipeOverride?.(allowed, ['/sites/Archive']);
        expect(get(denied, 'source.config.site.site_pattern.allow')).toEqual(['/sites/Engineering']);
        expect(get(denied, 'source.config.site.site_pattern.deny')).toEqual(['/sites/Archive']);
    });

    it('writes site paths to site.site_paths, which reads the listed sites without discovery', () => {
        const recipe = SHAREPOINT_SITE_PATHS.setValueOnRecipeOverride?.({}, ['/sites/Engineering']);
        expect(get(recipe, 'source.config.site.site_paths')).toEqual(['/sites/Engineering']);
    });
});
