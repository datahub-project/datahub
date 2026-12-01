import { Divider, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { GenericEntityProperties } from '@app/entityV2/shared/types';
import { EntityLinkList } from '@src/app/homeV2/reference/sections/EntityLinkList';

type Props = {
    directEntities: GenericEntityProperties[];
    indirectEntities: GenericEntityProperties[];
    loadMoreDirectEntities: () => void;
    loadMoreIndirectEntities: () => void;
    remainingDirectEntities: number;
    remainingIndirectEntities: number;
    showHealthIcon?: boolean;
    showDeprecatedIcon?: boolean;
};

const Container = styled.div`
    padding: 10px;
    background-color: ${(props) => props.theme.colors.bgSurface};
`;

const StyledDivider = styled(Divider)`
    margin: 12px 0;
`;

const SubHeader = styled(Text).attrs({ type: 'div', weight: 'bold' })``;

const Content = styled.div`
    padding: 0 3px;
`;

const ShowMoreWrapper = styled.div`
    margin-top: 5px;
    display: flex;
    justify-content: end;
`;

const UpstreamEntitiesList = ({
    directEntities,
    indirectEntities,
    loadMoreDirectEntities,
    loadMoreIndirectEntities,
    remainingDirectEntities,
    remainingIndirectEntities,
    showHealthIcon,
    showDeprecatedIcon,
}: Props) => {
    const { t } = useTranslation('entity.shared.stats');
    const { t: tc } = useTranslation('common.actions');
    return (
        <Container>
            <Content>
                {!!directEntities.length && (
                    <>
                        <SubHeader>{t('upstream.directUpstreams')}</SubHeader>
                        <EntityLinkList
                            entities={directEntities}
                            loading={false}
                            showMore={!!remainingDirectEntities}
                            showMoreCount={remainingDirectEntities}
                            onClickMore={loadMoreDirectEntities}
                            showMoreComponent={
                                <ShowMoreWrapper>
                                    <Text type="span" size="sm" weight="semiBold" color="textTertiary">
                                        {tc('showCountMoreCapitalized', { count: remainingDirectEntities })}
                                    </Text>
                                </ShowMoreWrapper>
                            }
                            showHealthIcon={showHealthIcon}
                            showDeprecatedIcon={showDeprecatedIcon}
                        />
                    </>
                )}

                {!!indirectEntities.length && (
                    <>
                        {!!directEntities.length && <StyledDivider />}
                        <SubHeader>{t('upstream.indirectUpstreams')}</SubHeader>
                        <EntityLinkList
                            entities={indirectEntities}
                            loading={false}
                            showMore={!!remainingIndirectEntities}
                            showMoreCount={remainingIndirectEntities}
                            onClickMore={loadMoreIndirectEntities}
                            showMoreComponent={
                                <ShowMoreWrapper>
                                    <Text type="span" size="sm" weight="semiBold" color="textTertiary">
                                        {tc('showCountMoreCapitalized', { count: remainingIndirectEntities })}
                                    </Text>
                                </ShowMoreWrapper>
                            }
                            showHealthIcon
                        />
                    </>
                )}
            </Content>
        </Container>
    );
};

export default UpstreamEntitiesList;
