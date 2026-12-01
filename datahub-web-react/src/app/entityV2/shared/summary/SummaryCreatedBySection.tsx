import { Heading } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import ActorPill from '@app/sharedV2/owners/ActorPill';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { Maybe, OwnerType } from '@types';

const StyledTitle = styled(Heading).attrs({ type: 'h3', size: 'md', weight: 'bold', color: 'text' })`
    display: flex;
    align-items: center;
    margin-bottom: 12px;
`;

const Details = styled.div`
    display: flex;
    align-items: center;
`;

const SectionContainer = styled.div`
    display: flex;
    flex-direction: column;
`;

type Props = {
    owner: Pick<OwnerType, 'type'> & { editableProperties?: Maybe<{ pictureLink?: Maybe<string> }> };
};

export default function SummaryCreatedBySection({ owner }: Props) {
    // This section shows ownership.owners[0], which is not the entity's creator — DataHub records no
    // human creator for ingested assets, and owners[0] is arbitrary (insertion order). Label it "Owner"
    // rather than the misleading "Created By".
    const { t } = useTranslation('common.labels');
    const entityRegistry = useEntityRegistry();

    const ownerName = owner && entityRegistry.getDisplayName(owner.type, owner);

    return (
        <>
            {!!ownerName && (
                <SectionContainer>
                    <StyledTitle>{t('owner')}</StyledTitle>
                    <Details>
                        <ActorPill actor={owner as OwnerType} />
                    </Details>
                </SectionContainer>
            )}
        </>
    );
}
