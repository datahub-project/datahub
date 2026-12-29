import { Plus } from '@phosphor-icons/react/dist/csr/Plus';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useEntityData, useMutationUrn, useRefetch } from '@app/entityV2/shared/EntityContext';
import { EMPTY_MESSAGES } from '@app/entityV2/shared/constants';
import EmptySectionText from '@app/entityV2/shared/containers/profile/sidebar/EmptySectionText';
import SectionActionButton from '@app/entityV2/shared/containers/profile/sidebar/SectionActionButton';
import { SidebarSection } from '@app/entityV2/shared/containers/profile/sidebar/SidebarSection';
import { useEntityDataExtractor } from '@app/entityV2/shared/containers/profile/sidebar/hooks/useEntityDataExtractor';
import { useIsReadOnly } from '@app/entityV2/shared/useIsReadOnly';
import { ENTITY_PROFILE_GLOSSARY_TERMS_ID } from '@app/onboarding/config/EntityProfileOnboardingConfig';
import AddTagTerm from '@app/sharedV2/tags/AddTagTerm';
import TagTermGroup from '@app/sharedV2/tags/TagTermGroup';

import { EntityType } from '@types';

const Content = styled.div`
    display: flex;
    align-items: start;
    justify-content: start;
    flex-wrap: wrap;
`;

interface Props {
    readOnly?: boolean;
    properties?: any;
}

export const SidebarGlossaryTermsSection = ({ readOnly, properties }: Props) => {
    const { t } = useTranslation('entity.shared.containers');
    const { entityType, entityData } = useEntityData();
    const refetch = useRefetch();
    const mutationUrn = useMutationUrn();
    const isReadOnly = useIsReadOnly();

    const [showAddModal, setShowAddModal] = useState(false);
    const [addModalType, setAddModalType] = useState<EntityType | undefined>(undefined);

    // Extract glossary terms using custom hook
    const { data: glossaryTerms, isEmpty: areTermsEmpty } = useEntityDataExtractor({
        customPath: properties?.customTermPath,
        defaultPath: 'glossaryTerms',
        arrayProperty: 'terms',
    });

    const existingTermUrns =
        glossaryTerms?.terms?.map((term: { term?: { urn?: string } }) => term.term?.urn).filter(Boolean) || [];

    const canEditTerms = !!entityData?.privileges?.canEditGlossaryTerms;

    return (
        <div id={ENTITY_PROFILE_GLOSSARY_TERMS_ID} data-testid="glossary-terms-section">
            <SidebarSection
                title={t('sidebar.glossaryTerms.sectionTitle')}
                content={
                    <Content>
                        {!areTermsEmpty ? (
                            <TagTermGroup
                                editableGlossaryTerms={glossaryTerms}
                                canAddTerm
                                canRemove={!isReadOnly}
                                entityUrn={mutationUrn}
                                entityType={entityType}
                                refetch={refetch}
                                readOnly={readOnly}
                                fontSize={12}
                                showAddButton={false}
                            />
                        ) : (
                            <EmptySectionText message={EMPTY_MESSAGES.terms.title} />
                        )}
                    </Content>
                }
                extra={
                    <SectionActionButton
                        icon={Plus}
                        onClick={(event) => {
                            setShowAddModal(true);
                            setAddModalType(EntityType.GlossaryTerm);
                            event.stopPropagation();
                        }}
                        actionPrivilege={canEditTerms}
                        dataTestId="add-terms-button"
                    />
                }
            />
            <AddTagTerm
                entityUrn={mutationUrn}
                entityType={entityType}
                showAddModal={showAddModal}
                setShowAddModal={setShowAddModal}
                addModalType={addModalType}
                refetch={refetch}
                existingUrns={existingTermUrns}
            />
        </div>
    );
};
