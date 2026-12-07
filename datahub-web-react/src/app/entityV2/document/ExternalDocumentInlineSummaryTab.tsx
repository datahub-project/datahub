import React from 'react';

import LazyOkfFrontmatterCard from '@app/entityV2/document/okf/LazyOkfFrontmatterCard';
import { ExternalDocumentInlineContentSection } from '@app/entityV2/document/preview/ExternalDocumentInlineContentSection';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import SummaryTab from '@app/entityV2/summary/SummaryTab';

import { Document } from '@types';

export default function ExternalDocumentInlineSummaryTab() {
    const { urn, entityData } = useEntityData();
    const document = entityData as Document | null;

    return (
        <SummaryTab
            properties={{
                preContent: (
                    <>
                        <LazyOkfFrontmatterCard key={urn} okfProperties={document?.okfProperties} />
                        <ExternalDocumentInlineContentSection />
                    </>
                ),
            }}
        />
    );
}
