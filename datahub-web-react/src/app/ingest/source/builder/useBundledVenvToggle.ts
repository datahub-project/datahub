import { useCallback, useRef } from 'react';

/**
 * CLI version that makes the executor run from the venv pre-built into its image. The server keeps
 * it even when it takes every other CLI version from its version matrix.
 */
export const BUNDLED_CLI_VERSION = 'bundled';

/**
 * Backs the "Use bundled venv" checkbox shown instead of the CLI version input when the server takes
 * CLI versions from its version matrix. Only ticking or unticking changes the stored version, and
 * unticking restores the version the source had before, so a pin kept for the matrix is not lost.
 */
export function useBundledVenvToggle(version: string | null | undefined, setVersion: (version: string) => void) {
    const previousVersion = useRef(version && version !== BUNDLED_CLI_VERSION ? version : '');
    const isBundled = version === BUNDLED_CLI_VERSION;

    const setBundled = useCallback(
        (bundled: boolean) => {
            if (bundled) {
                if (version && version !== BUNDLED_CLI_VERSION) {
                    previousVersion.current = version;
                }
                setVersion(BUNDLED_CLI_VERSION);
            } else {
                setVersion(previousVersion.current);
            }
        },
        [version, setVersion],
    );

    return { isBundled, setBundled };
}
