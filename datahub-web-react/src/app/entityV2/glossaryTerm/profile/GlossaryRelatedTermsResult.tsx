import { Typography } from 'antd';
import React, { useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import AddRelatedTermsModal from '@app/entityV2/glossaryTerm/profile/AddRelatedTermsModal';
import RelatedTerm from '@app/entityV2/glossaryTerm/profile/RelatedTerm';
import { RelatedTermTypes, getRelatedTermTypeLabel } from '@app/entityV2/glossaryTerm/profile/RelatedTermTypes';
import { EmptyTab } from '@app/entityV2/shared/components/styled/EmptyTab';
import { Message } from '@app/sharedV2/Message';
import { CustomIcon } from '@app/sharedV2/icons/customIcons/CustomIcon';
import addTerm from '@app/sharedV2/icons/customIcons/add-term.svg';
import { Button } from '@src/alchemy-components';

import { TermRelationshipType } from '@types';

type RelatedTermListItem = {
    entity?: { urn?: string | null } | null;
} | null;

type Props = {
    glossaryRelatedTermType: string;
    glossaryRelatedTermResult: ReadonlyArray<RelatedTermListItem>;
};

const ListWrapper = styled.div`
    display: flex;
    padding: 0 16px;
    flex-direction: column;
    width: 100%;
`;

const ListContainer = styled.div`
    display: flex;
    flex-direction: column;
    gap: 16px;
`;

const TitleContainer = styled.div`
    align-items: center;
    display: flex;
    justify-content: space-between;
    padding: 10px 20px;
    margin-bottom: 10px;
`;

const messageStyle = { marginTop: '10%' };

export default function GlossaryRelatedTermsResult({ glossaryRelatedTermType, glossaryRelatedTermResult }: Props) {
    const { t } = useTranslation('entity.types');
    const { t: tf } = useTranslation('common.feedback');
    const [isShowingAddModal, setIsShowingAddModal] = useState(false);
    const glossaryRelatedTermUrns = glossaryRelatedTermResult.flatMap((item) => {
        const itemUrn = item?.entity?.urn;
        return itemUrn ? [itemUrn] : [];
    });
    const contentLoading = false;
    const relationshipType =
        glossaryRelatedTermType === RelatedTermTypes.hasRelatedTerms ||
        glossaryRelatedTermType === RelatedTermTypes.containedBy
            ? TermRelationshipType.HasA
            : TermRelationshipType.IsA;
    // Contained by and Inherited by are stored on the other term; terms are added to them from that term.
    const isIncoming =
        glossaryRelatedTermType === RelatedTermTypes.containedBy ||
        glossaryRelatedTermType === RelatedTermTypes.isAChildren;

    return (
        <>
            {contentLoading ? (
                <Message type="loading" content={tf('loading')} style={messageStyle} />
            ) : (
                <ListWrapper>
                    <TitleContainer>
                        <Typography.Title style={{ margin: '0' }} level={3}>
                            {getRelatedTermTypeLabel(glossaryRelatedTermType)}
                        </Typography.Title>
                        {!isIncoming && (
                            <Button
                                variant="text"
                                onClick={() => setIsShowingAddModal(true)}
                                data-testid="add-related-term-button"
                            >
                                <CustomIcon iconSvg={addTerm} /> {t('glossaryTerm.addTerms')}
                            </Button>
                        )}
                    </TitleContainer>
                    <ListContainer>
                        {glossaryRelatedTermUrns.map((urn) => (
                            <RelatedTerm
                                key={urn}
                                urn={urn}
                                relationshipType={relationshipType}
                                isIncoming={isIncoming}
                            />
                        ))}
                    </ListContainer>
                    {glossaryRelatedTermUrns.length === 0 && (
                        <EmptyTab tab={glossaryRelatedTermType.toLocaleLowerCase()} />
                    )}
                </ListWrapper>
            )}
            {isShowingAddModal && (
                <AddRelatedTermsModal onClose={() => setIsShowingAddModal(false)} relationshipType={relationshipType} />
            )}
        </>
    );
}
