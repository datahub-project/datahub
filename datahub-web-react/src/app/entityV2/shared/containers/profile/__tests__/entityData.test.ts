import { getDataForEntityType } from '@app/entityV2/shared/containers/profile/entityData';

describe('getDataForEntityType', () => {
    const entityWith = (isSnapshot: boolean) => ({
        privileges: { canEditTags: true },
        versionProperties: { isSnapshot },
    });

    it('drops the edit rights of a snapshot', () => {
        expect(getDataForEntityType({ data: entityWith(true) })?.privileges?.canEditTags).toBe(false);
    });

    it('keeps the edit rights of a live entity', () => {
        expect(getDataForEntityType({ data: entityWith(false) })?.privileges?.canEditTags).toBe(true);
    });
});
