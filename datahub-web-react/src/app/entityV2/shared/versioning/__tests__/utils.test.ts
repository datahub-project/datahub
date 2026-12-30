import { getLiveVersion, getVersionLabel, toReadOnlyPrivileges } from '@app/entityV2/shared/versioning/utils';

import { EntityPrivileges } from '@types';

vi.mock('i18next', () => ({ default: { t: () => 'Live' } }));

describe('getVersionLabel', () => {
    it('reads "Live" for the live entity of a snapshot set', () => {
        expect(getVersionLabel({ isHead: true, version: { versionTag: 'HEAD' } })).toBe('Live');
    });

    it('keeps the tag of every other version, even one that is itself called HEAD', () => {
        expect(getVersionLabel({ isHead: false, version: { versionTag: '3' } })).toBe('3');
        expect(getVersionLabel({ isHead: false, version: { versionTag: 'HEAD' } })).toBe('HEAD');
    });

    it('is empty without a version', () => {
        expect(getVersionLabel(undefined)).toBeUndefined();
    });
});

describe('getLiveVersion', () => {
    const head = { urn: 'urn:li:dataset:1', type: 'DATASET' };

    it('is the head of a snapshot set', () => {
        const live = { ...head, versionProperties: { isHead: true } };
        expect(getLiveVersion({ head: live } as never)).toBe(live);
    });

    it('is empty for an ordinary set and for a head the viewer may not see', () => {
        expect(getLiveVersion({ head: null } as never)).toBeUndefined();
        expect(getLiveVersion({ head } as never)).toBeUndefined();
    });
});

describe('toReadOnlyPrivileges', () => {
    it('keeps the rights to view and drops the rights to change', () => {
        const privileges = {
            canEditTags: true,
            canManageEntity: true,
            canViewDatasetUsage: true,
            canViewDatasetProfile: false,
        } as EntityPrivileges;

        expect(toReadOnlyPrivileges(privileges)).toEqual({
            canEditTags: false,
            canManageEntity: false,
            canViewDatasetUsage: true,
            canViewDatasetProfile: false,
        });
    });
});
