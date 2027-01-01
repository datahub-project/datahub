import { Select } from 'antd';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components/macro';

import { UnionType } from '@app/search/utils/constants';

type Props = {
    unionType: UnionType;
    onUpdate: (newValue: UnionType) => void;
    disabled?: boolean;
};

const { Option } = Select;

const StyledSelect = styled(Select)`
    border-radius: 5px;

    /* antd 6 paints the select root, which the global borderless reset clears with !important */
    &&&.ant-select-borderless {
        background: ${(props) => props.theme.colors.border} !important;
        /* antd 5 kept 18px after the value for the (hidden) arrow; antd 6 keeps none */
        padding-inline-end: 19px;
    }
`;

export const AdvancedSearchFilterOverallUnionTypeSelect = ({ unionType, onUpdate, disabled = false }: Props) => {
    const { t } = useTranslation('search');
    return (
        <>
            <StyledSelect
                showArrow={false}
                bordered={false}
                disabled={disabled}
                // these values are just for display purposes- the actual value is the unionType prop
                value={unionType === UnionType.AND ? t('advancedSearch.allFilters') : t('advancedSearch.anyFilter')}
                onChange={(newValue) => {
                    if ((newValue as any) !== unionType) {
                        onUpdate(newValue as any);
                    }
                }}
                size="small"
                dropdownMatchSelectWidth={false}
            >
                <Option value={UnionType.AND}>{t('advancedSearch.allFilters')}</Option>
                <Option value={UnionType.OR}>{t('advancedSearch.anyFilter')}</Option>
            </StyledSelect>
        </>
    );
};
