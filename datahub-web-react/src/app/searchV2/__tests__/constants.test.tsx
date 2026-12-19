import { FIELD_TO_LABEL, HAS_LOGICAL_PARENT_FILTER_NAME, ORDERED_FIELDS } from '@app/searchV2/utils/constants';

describe('constants', () => {
    it('ensure that all ordered fields have a corresponding label', () => {
        expect(ORDERED_FIELDS.filter((field) => !Object.keys(FIELD_TO_LABEL).includes(field)).length).toEqual(0);
    });

    it('labels the logical model filter with its own name, not the field name', () => {
        const label = FIELD_TO_LABEL[HAS_LOGICAL_PARENT_FILTER_NAME];
        expect(label).toBeTruthy();
        expect(label).not.toEqual(HAS_LOGICAL_PARENT_FILTER_NAME);
    });
});
