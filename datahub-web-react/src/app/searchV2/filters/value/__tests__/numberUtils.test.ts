import { parseNumberInput } from '@app/searchV2/filters/value/numberUtils';

describe('parseNumberInput', () => {
    it('parses integers, decimals and negatives', () => {
        expect(parseNumberInput('42')).toBe(42);
        expect(parseNumberInput(' 3.5 ')).toBe(3.5);
        expect(parseNumberInput('-10')).toBe(-10);
    });

    it('returns undefined for empty or non-numeric text', () => {
        expect(parseNumberInput('')).toBeUndefined();
        expect(parseNumberInput('   ')).toBeUndefined();
        expect(parseNumberInput('abc')).toBeUndefined();
        expect(parseNumberInput('Infinity')).toBeUndefined();
    });
});
