import React from 'react';
import { useTranslation } from 'react-i18next';

import LazyOkfFrontmatterCard from '@app/entityV2/document/okf/LazyOkfFrontmatterCard';
import { ExternalDocumentInlineContentSection } from '@app/entityV2/document/preview/ExternalDocumentInlineContentSection';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import SummaryTab from '@app/entityV2/summary/SummaryTab';
import {
    getShownFallbackDescription,
    useDisplayedDescription,
} from '@app/entityV2/summary/documentation/useDescriptionUtils';

import { Document } from '@types';

export default function ExternalDocumentInlineSummaryTab() {
    const { t } = useTranslation('entity.types');
    const { urn, entityData } = useEntityData();
    const document = entityData as Document | null;
    const okfProperties = document?.okfProperties;

    const displayedDescription = useDisplayedDescription();
    const okfDescription = okfProperties?.raw ? okfProperties.description : undefined;
    const fallbackDescription = okfDescription
        ? { text: okfDescription, sourceLabel: t('document.okf.descriptionSource') }
        : undefined;
    // Same rule as AboutSection: while About shows the OKF description, the card leaves it out.
    const showOkfDescriptionInAbout = !!getShownFallbackDescription(displayedDescription, fallbackDescription);

    return (
        <SummaryTab
            properties={{
                preContent: (
                    <>
                        <LazyOkfFrontmatterCard
                            key={urn}
                            okfProperties={okfProperties}
                            hideDescription={showOkfDescriptionInAbout}
                        />
                        <ExternalDocumentInlineContentSection />
                    </>
                ),
                fallbackDescription,
            }}
        />
    );
}
