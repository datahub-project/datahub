import { getVersionLabel } from '@app/entityV2/shared/versioning/utils';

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
