import { Typography } from 'antd';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useMutationUrn } from '@app/entityV2/shared/EntityContext';
import { UpdateDeprecationModal } from '@app/entityV2/shared/EntityDropdown/UpdateDeprecationModal';
import CreateEntityAnnouncementModal from '@app/entityV2/shared/announce/CreateEntityAnnouncementModal';
import { DeprecationIcon } from '@app/entityV2/shared/components/styled/DeprecationIcon';
import { FieldPopularity } from '@app/entityV2/shared/tabs/Dataset/Schema/components/SchemaFieldDrawer/FieldPopularity';
import { useIsReadOnly } from '@app/entityV2/shared/useIsReadOnly';
import SchemaEditableContext from '@app/sharedV2/SchemaEditableContext';
import { Button } from '@src/alchemy-components';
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

const DetailLabel = styled(Typography.Text)`
    color: ${(props) => props.theme.colors.text};
    font-size: 12px;
    font-weight: 600;
    line-height: 16px;
`;

const DetailValue = styled(Typography.Text)`
    color: ${(props) => props.theme.colors.textSecondary};
    opacity: 0.5;
    font-size: 12px;
    font-weight: 500;
    line-height: 16px;
    width: max-content;
`;

const StyledButton = styled(Button)`
    padding-left: 4px;
    padding-right: 4px;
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
    const isReadOnly = useIsReadOnly();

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
                    <DetailLabel>{t('fieldDetails.popularity')}</DetailLabel>
                    <DetailValue>
                        <FieldPopularity
                            isFieldSelected={false}
                            usageStats={usageStats}
                            fieldPath={fieldPath}
                            displayOnDrawer
                        />
                    </DetailValue>
                </PopularityContainer>
                <NotesWrapper>
                    <DetailLabel>{t('fieldDetails.notes')}</DetailLabel>
                    {isSchemaEditable && (
                        <StyledButton
                            variant="text"
                            size="sm"
                            color="gray"
                            onClick={() => {
                                setIsPostModalVisible(true);
                            }}
                        >
                            {t('fieldDetails.addNote')}
                        </StyledButton>
                    )}
                </NotesWrapper>
                <DeprecationWrapper>
                    <DetailLabel>{t('fieldDetails.deprecation')}</DetailLabel>
                    {!deprecation?.deprecated && !isReadOnly && (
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
                                showUndeprecate={!isReadOnly}
                                refetch={refetch}
                                // default zIndex of the popover
                                zIndexOverride={1030}
                            />
                            {!isReadOnly && (
                                <MarkAsDeprecatedButtonContainer>
                                    <MarkAsDeprecatedButton
                                        onClick={() => setIsDeprecationModalVisible(true)}
                                        internalText={te('deprecation.editDeprecated')}
                                    />
                                </MarkAsDeprecatedButtonContainer>
                            )}
                        </>
                    )}
                </DeprecationWrapper>
            </FieldDetailsContent>
        </FieldDetailsWrapper>
    );
};
