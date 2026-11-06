import { Button, Text } from '@components';
import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { CaretUp } from '@phosphor-icons/react/dist/csr/CaretUp';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { ExtendedSchemaFields } from '@app/entityV2/dataset/profile/schema/utils/types';

const HeaderWrapper = styled.div`
    position: absolute;
    align-self: flex-end;
    display: flex;
    justify-content: center;
    align-self: center;
    margin-bottom: 16px;
    padding: 2px 4px;
    background: ${(props) => props.theme.colors.bgSurface};
    opacity: 0.8;
    border-radius: 15.5px;
    width: max-content;
    color: ${(props) => props.theme.colors.textSecondary};
    bottom: 0px;
`;

const FieldIndexText = styled(Text)`
    margin: 0 8px;
`;

const ButtonsWrapper = styled.div`
    display: flex;
    flex-direction: column;
    align-items: center;
`;

interface Props {
    expandedFieldIndex?: number;
    selectPreviousField: () => void;
    selectNextField: () => void;
    displayedRows: ExtendedSchemaFields[];
}

export default function DrawerFooter({
    expandedFieldIndex = 0,
    selectPreviousField,
    selectNextField,
    displayedRows,
}: Props) {
    const { t } = useTranslation('entity.profile.schema');
    return (
        <HeaderWrapper>
            <ButtonsWrapper>
                <Button variant="text" color="gray" isCircle icon={{ icon: CaretUp }} onClick={selectPreviousField} />
                <FieldIndexText type="span" size="sm" weight="bold" color="text">
                    {t('fieldDrawer.fieldNavigation', {
                        count: displayedRows.length,
                        current: expandedFieldIndex + 1,
                        total: displayedRows.length,
                    })}
                </FieldIndexText>
                <Button variant="text" color="gray" isCircle icon={{ icon: CaretDown }} onClick={selectNextField} />
            </ButtonsWrapper>
        </HeaderWrapper>
    );
}
