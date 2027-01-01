import { createContext } from 'react';

export interface ProbeContextValue {
    // The recipe being edited, as YAML.
    recipe: string;
    version?: string | null;
    executorId?: string | null;
    ingestionSourceUrn?: string;
}

/** What a field needs to ask the recipe's source what it contains. */
export const ProbeContext = createContext<ProbeContextValue | null>(null);
