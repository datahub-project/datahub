import React from 'react';
import { useTranslation } from 'react-i18next';

import OkfFrontmatterCard from '@app/entityV2/document/okf/OkfFrontmatterCard';
import { ExternalDocumentInlineContentSection } from '@app/entityV2/document/preview/ExternalDocumentInlineContentSection';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { getAssetDescriptionDetails } from '@app/entityV2/shared/tabs/Documentation/utils';
import SummaryTab from '@app/entityV2/summary/SummaryTab';

import { Document } from '@types';

export default function ExternalDocumentInlineSummaryTab() {
    const { t } = useTranslation('entity.types');
    const { urn, entityData } = useEntityData();
    const document = entityData as Document | null;
    const okfProperties = document?.okfProperties;

    // The OKF description fills the About section only while DataHub has no description of its own;
    // then the card leaves it out so the page does not show it twice.
    const { displayedDescription } = getAssetDescriptionDetails({ entityProperties: entityData });
    const okfDescription = okfProperties?.raw ? okfProperties.description : undefined;
    const showOkfDescriptionInAbout = !displayedDescription && !!okfDescription;

    return (
        <SummaryTab
            properties={{
                preContent: (
                    <>
                        <OkfFrontmatterCard
                            key={urn}
                            okfProperties={okfProperties}
                            hideDescription={showOkfDescriptionInAbout}
                        />
                        <ExternalDocumentInlineContentSection />
                    </>
                ),
                fallbackDescription: okfDescription
                    ? { text: okfDescription, sourceLabel: t('document.okf.descriptionSource') }
                    : undefined,
            }}
        />
    );
}
