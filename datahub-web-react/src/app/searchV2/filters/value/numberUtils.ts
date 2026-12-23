/** Parses a typed number for a numeric filter; undefined when empty or not a finite number. */
export const parseNumberInput = (raw: string): number | undefined => {
    const trimmed = raw.trim();
    if (trimmed === '') return undefined;
    const parsed = Number(trimmed);
    return Number.isFinite(parsed) ? parsed : undefined;
};
