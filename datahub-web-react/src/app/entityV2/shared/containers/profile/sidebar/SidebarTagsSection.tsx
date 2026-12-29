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
import { ENTITY_PROFILE_TAGS_ID } from '@app/onboarding/config/EntityProfileOnboardingConfig';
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

export const SidebarTagsSection = ({ readOnly, properties }: Props) => {
    const { t: tl } = useTranslation('common.labels');
    const { entityType, entityData } = useEntityData();
    const refetch = useRefetch();
    const mutationUrn = useMutationUrn();
    const isReadOnly = useIsReadOnly();

    const [showAddModal, setShowAddModal] = useState(false);
    const [addModalType, setAddModalType] = useState<EntityType | undefined>(undefined);

    // Extract tags using custom hook
    const { data: tags, isEmpty: areTagsEmpty } = useEntityDataExtractor({
        customPath: properties?.customTagPath,
        defaultPath: 'globalTags',
        arrayProperty: 'tags',
    });

    const existingTagUrns = tags?.tags?.map((t: { tag?: { urn?: string } }) => t.tag?.urn).filter(Boolean) || [];

    const canEditTags = !!entityData?.privileges?.canEditTags;

    return (
        <div id={ENTITY_PROFILE_TAGS_ID}>
            <SidebarSection
                title={tl('tags')}
                content={
                    <Content>
                        {!areTagsEmpty ? (
                            <TagTermGroup
                                editableTags={tags}
                                canAddTag
                                canRemove={!isReadOnly}
                                showEmptyMessage
                                entityUrn={mutationUrn}
                                entityType={entityType}
                                refetch={refetch}
                                readOnly={readOnly}
                                fontSize={12}
                                showAddButton={false}
                            />
                        ) : (
                            <EmptySectionText message={EMPTY_MESSAGES.tags.title} />
                        )}
                    </Content>
                }
                extra={
                    <SectionActionButton
                        icon={Plus}
                        onClick={(event) => {
                            setShowAddModal(true);
                            setAddModalType(EntityType.Tag);
                            event.stopPropagation();
                        }}
                        actionPrivilege={canEditTags}
                        dataTestId="add-tags-button"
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
                existingUrns={existingTagUrns}
            />
        </div>
    );
};
