import { Alert, Button } from '@components';
import React, { useCallback } from 'react';
import { useTranslation } from 'react-i18next';

import { ActionsBar } from '@components/components/ActionsBar/ActionsBar';

import analytics, { EventType } from '@app/analytics';
import { usePageTemplateContext } from '@app/homeV3/context/PageTemplateContext';

export default function EditDefaultTemplateBar() {
    const { t } = useTranslation('home.v3');
    const { t: tc } = useTranslation('common.actions');
    const { setIsEditingGlobalTemplate, isEditingGlobalTemplate } = usePageTemplateContext();

    const onClick = useCallback(() => {
        setIsEditingGlobalTemplate(false);
        analytics.event({
            type: EventType.HomePageTemplateGlobalTemplateEditingDone,
        });
    }, [setIsEditingGlobalTemplate]);

    if (!isEditingGlobalTemplate) return null;

    return (
        <ActionsBar dataTestId="editing-default-template-bar">
            <Alert variant="error" title={t('defaultTemplateBar.editingWarning')} />
            <Button onClick={onClick} data-testid="finish-editing-default-template">
                {tc('done')}
            </Button>
        </ActionsBar>
    );
}
