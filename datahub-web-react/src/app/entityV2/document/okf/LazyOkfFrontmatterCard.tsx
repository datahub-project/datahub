import React, { Suspense, lazy } from 'react';

import { ErrorBoundary } from '@app/sharedV2/ErrorHandling/ErrorBoundary';

import { OkfProperties } from '@types';

// Only OKF documents need the card, so its code loads on demand instead of joining the document summary chunk.
const OkfFrontmatterCard = lazy(() => import('@app/entityV2/document/okf/OkfFrontmatterCard'));

type Props = {
    okfProperties?: OkfProperties | null;
    /** Set where the page already shows the OKF description elsewhere (the About section). */
    hideDescription?: boolean;
};

/** The OKF properties card, loaded only for documents that have OKF frontmatter. */
export default function LazyOkfFrontmatterCard({ okfProperties, hideDescription }: Props) {
    // An okfProperties aspect without `raw` means the document is not (or no longer) an OKF concept.
    if (!okfProperties?.raw) return null;
    return (
        // If the card's chunk fails to load, leave it out rather than break the document page.
        <ErrorBoundary fallback={() => null}>
            <Suspense fallback={null}>
                <OkfFrontmatterCard okfProperties={okfProperties} hideDescription={hideDescription} />
            </Suspense>
        </ErrorBoundary>
    );
}
