import { Divider, Text } from '@components';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { getFormAssociations } from '@app/entityV2/shared/containers/profile/sidebar/FormInfo/utils';
import FormItem from '@app/entityV2/shared/entityForm/FormSelectionModal/FormItem';

const FormSelectorWrapper = styled(Text).attrs({ type: 'div', size: 'md' })``;

const Subheader = styled.div`
    margin-bottom: 8px;
`;

const StyledDivider = styled(Divider)`
    margin: 8px 0;
`;

interface Props {
    selectFormUrn: (urn: string) => void;
}

export default function FormSelector({ selectFormUrn }: Props) {
    const { t } = useTranslation('entity.form');
    const { entityData } = useEntityData();
    const formAssociations = getFormAssociations(entityData);

    return (
        <FormSelectorWrapper>
            <Subheader>{t('selectFormDescription')}</Subheader>
            {formAssociations.map((formAssociation, index) => (
                <div key={formAssociation.form.urn}>
                    <FormItem formAssociation={formAssociation} selectFormUrn={selectFormUrn} />
                    {index !== formAssociations.length - 1 && <StyledDivider />}
                </div>
            ))}
        </FormSelectorWrapper>
    );
}
