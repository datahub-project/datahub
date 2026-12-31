import { getContrast, mix } from 'polished';
import { DefaultTheme } from 'styled-components';

import { Theme } from '@src/conf/theme/types';

// Kept apart from ontologyGraph.utils, which imports the graph's React Flow components: pills on
// term pages, the settings page and the sidebar use these, and must not load React Flow.

// The color picker's preset colors that are the same in every theme. A relationship type without a
// picked color is drawn in one of these, so its color doesn't shift with the theme and saving it
// from the picker changes nothing.
export const RELATIONSHIP_COLORS: (keyof Theme['colors'])[] = [
    'chartsBlueMedium',
    'colorPickerOrange',
    'chartsSeafoamLow',
    'colorPickerBlue',
    'colorPickerCobalt',
    'chartsWineMedium',
    'colorPickerTangerine',
    'tagsTrueYellowIcon',
    'colorPickerBrown',
    'colorPickerDarkGreen',
    'colorPickerOlive',
];

/** Map a relationship type to a stable index into RELATIONSHIP_COLORS (same type -> same index). */
export function relationshipColorIndex(relationshipType: string): number {
    let hash = 0;
    for (let i = 0; i < relationshipType.length; i++) {
        hash = (hash * 31 + relationshipType.charCodeAt(i)) % 1000003;
    }
    return Math.abs(hash) % RELATIONSHIP_COLORS.length;
}

/** A relationship type's color: the picked one, else the one generated for its type. */
export function relationshipColor(theme: DefaultTheme, colorIndex: number, customColor?: string | null): string {
    return customColor || (theme.colors[RELATIONSHIP_COLORS[colorIndex]] as string);
}

/** WCAG 2.x AA: 4.5:1 for text, 3:1 for graphics such as an edge line. */
export const TEXT_CONTRAST = 4.5;
export const GRAPHIC_CONTRAST = 3;

// How much of the picked color tints a pill's fill, matching glossary term and tag tints.
const FILL_TINT = 0.12;
const STEP = 0.05;

// Edges and pills ask for the same few colors on every render; the contrast search isn't free.
const readableColorCache = new Map<string, string>();

/**
 * The picked color, mixed toward `toward` (the theme's text color) only as far as it takes to reach
 * `minContrast` against `background`. A color that already reads well is left as picked; a dark pick
 * on a dark canvas is lightened, a pale pick on a light one darkened.
 */
export function readableColor(color: string, toward: string, background: string, minContrast: number): string {
    const key = `${color}|${toward}|${background}|${minContrast}`;
    const cached = readableColorCache.get(key);
    if (cached) return cached;
    const result = findReadableColor(color, toward, background, minContrast);
    readableColorCache.set(key, result);
    return result;
}

function findReadableColor(color: string, toward: string, background: string, minContrast: number): string {
    try {
        for (let towardWeight = 0; towardWeight <= 1; towardWeight += STEP) {
            const candidate = mix(towardWeight, toward, color);
            if (getContrast(candidate, background) >= minContrast) return candidate;
        }
        return toward;
    } catch {
        // polished throws on colors it can't parse; the theme's text color always reads.
        return toward;
    }
}

/** A custom-colored pill's fill and text, the text guaranteed AA against the fill. */
export function customPillColors(color: string, text: string, bg: string): { backgroundColor: string; color: string } {
    let backgroundColor = bg;
    try {
        backgroundColor = mix(FILL_TINT, color, bg);
    } catch {
        // Unparseable picked color: fall back to the plain surface.
    }
    return { backgroundColor, color: readableColor(color, text, backgroundColor, TEXT_CONTRAST) };
}
