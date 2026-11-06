import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useMutationUrn } from '@app/entityV2/shared/EntityContext';
import { UpdateDeprecationModal } from '@app/entityV2/shared/EntityDropdown/UpdateDeprecationModal';
import CreateEntityAnnouncementModal from '@app/entityV2/shared/announce/CreateEntityAnnouncementModal';
import { DeprecationIcon } from '@app/entityV2/shared/components/styled/DeprecationIcon';
import { FieldPopularity } from '@app/entityV2/shared/tabs/Dataset/Schema/components/SchemaFieldDrawer/FieldPopularity';
import SchemaEditableContext from '@app/sharedV2/SchemaEditableContext';
import { Button, Text } from '@src/alchemy-components';
import MarkAsDeprecatedButton from '@src/app/entityV2/shared/components/styled/MarkAsDeprecatedButton';

import { Deprecation, SubResourceType, UsageQueryResult } from '@types';

const FieldDetailsWrapper = styled.div`
    padding: 16px 12px;
`;

const FieldDetailsContent = styled.div`
    display: flex;
    gap: 10px;
    border-bottom: 1px solid;
    border-color: ${(props) => props.theme.colors.border};
    padding-bottom: 16px;
    & > div {
        &:not(:first-child) {
            border-left: 1px solid;
            border-color: ${(props) => props.theme.colors.border};
        }
    }
`;

const PopularityContainer = styled.div`
    display: flex;
    flex-direction: column;
    gap: 5px;
    padding: 0px 12px;
`;

const NotesWrapper = styled.div`
    align-items: start;
    display: flex;
    flex-direction: column;
    padding: 0px 16px;
`;

const DeprecationWrapper = styled.div`
    align-items: start;
    display: flex;
    flex-direction: column;
    padding: 0px 16px;
`;

const MarkAsDeprecatedButtonContainer = styled.div`
    margin-left: -4px;
`;

const DetailValue = styled(Text)`
    width: max-content;
`;

type FieldDetailsProps = {
    fieldPath: string | null;
    deprecation?: Deprecation | null;
    usageStats?: UsageQueryResult | null;
    refetch?: () => void;
    refetchNotes?: () => void;
};

export const FieldDetails = ({ fieldPath, deprecation, usageStats, refetch, refetchNotes }: FieldDetailsProps) => {
    const { t } = useTranslation('entity.profile.schema');
    const { t: te } = useTranslation('entity.shared.entityDropdown');
    const isSchemaEditable = React.useContext(SchemaEditableContext);
    const [isDeprecationModalVisible, setIsDeprecationModalVisible] = useState(false);
    const [isPostModalVisible, setIsPostModalVisible] = useState(false);

    const datasetUrn = useMutationUrn();

    return (
        <FieldDetailsWrapper>
            {isDeprecationModalVisible && (
                <UpdateDeprecationModal
                    urns={[datasetUrn || '']}
                    resourceRefs={[
                        {
                            resourceUrn: datasetUrn,
                            subResource: fieldPath,
                            subResourceType: SubResourceType.DatasetField,
                        },
                    ]}
                    initialDeprecation={deprecation?.deprecated ? deprecation : null}
                    onClose={() => setIsDeprecationModalVisible(false)}
                    refetch={refetch}
                />
            )}
            {isPostModalVisible && (
                <CreateEntityAnnouncementModal
                    subResource={fieldPath}
                    urn={datasetUrn}
                    onClose={() => setIsPostModalVisible(false)}
                    onCreate={refetchNotes}
                />
            )}
            <FieldDetailsContent>
                <PopularityContainer>
                    <Text type="span" size="sm" weight="semiBold" color="text" lineHeight="xs">
                        {t('fieldDetails.popularity')}
                    </Text>
                    <DetailValue type="span" size="sm" weight="medium" color="textTertiary" lineHeight="xs">
                        <FieldPopularity
                            isFieldSelected={false}
                            usageStats={usageStats}
                            fieldPath={fieldPath}
                            displayOnDrawer
                        />
                    </DetailValue>
                </PopularityContainer>
                <NotesWrapper>
                    <Text type="span" size="sm" weight="semiBold" color="text" lineHeight="xs">
                        {t('fieldDetails.notes')}
                    </Text>
                    {isSchemaEditable && (
                        <Button
                            variant="text"
                            size="sm"
                            color="gray"
                            onClick={() => {
                                setIsPostModalVisible(true);
                            }}
                        >
                            {t('fieldDetails.addNote')}
                        </Button>
                    )}
                </NotesWrapper>
                <DeprecationWrapper>
                    <Text type="span" size="sm" weight="semiBold" color="text" lineHeight="xs">
                        {t('fieldDetails.deprecation')}
                    </Text>
                    {!deprecation?.deprecated && (
                        <MarkAsDeprecatedButtonContainer>
                            <MarkAsDeprecatedButton onClick={() => setIsDeprecationModalVisible(true)} />
                        </MarkAsDeprecatedButtonContainer>
                    )}
                    {!!deprecation?.deprecated && (
                        <>
                            <DeprecationIcon
                                urn={datasetUrn}
                                subResource={fieldPath}
                                subResourceType={SubResourceType.DatasetField}
                                deprecation={deprecation}
                                showUndeprecate
                                refetch={refetch}
                                // default zIndex of the popover
                                zIndexOverride={1030}
                            />
                            <MarkAsDeprecatedButtonContainer>
                                <MarkAsDeprecatedButton
                                    onClick={() => setIsDeprecationModalVisible(true)}
                                    internalText={te('deprecation.editDeprecated')}
                                />
                            </MarkAsDeprecatedButtonContainer>
                        </>
                    )}
                </DeprecationWrapper>
            </FieldDetailsContent>
        </FieldDetailsWrapper>
    );
};
