import { Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { AcrylDatasetAssertionsList } from '@app/entityV2/shared/tabs/Dataset/Validations/AcrylAssertionsList';
import { DataContractCategoryType } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/builder/types';
import { getDataContractCategoryLabel } from '@app/entityV2/shared/tabs/Dataset/Validations/contract/utils';

import { Assertion } from '@types';

const Category = styled(Text)`
    padding: 20px;
    background-color: ${(props) => props.theme.colors.bgSurface};
    border-radius: 4px;
`;

type Props = {
    category: DataContractCategoryType;
    multiple?: boolean;
    assertions: Assertion[];
    selectedUrns: string[];
    onSelect: (assertionUrn: string) => void;
};

/**
 * Used for selecting the assertions that are part of a data contract
 */
export const DataContractAssertionGroupSelect = ({
    category,
    assertions,
    multiple = true,
    selectedUrns,
    onSelect,
}: Props) => {
    const { t } = useTranslation('entity.profile.validations');
    return (
        <>
            <Category type="div" weight="bold">
                {getDataContractCategoryLabel(category)}{' '}
                <Text type="span" color="textSecondary">
                    {' '}
                    {!multiple && t('contractBuilder.chooseOne')}
                </Text>
            </Category>
            <AcrylDatasetAssertionsList
                assertions={assertions}
                showMenu={false}
                showSelect
                selectedUrns={selectedUrns}
                onSelect={onSelect}
            />
        </>
    );
};
