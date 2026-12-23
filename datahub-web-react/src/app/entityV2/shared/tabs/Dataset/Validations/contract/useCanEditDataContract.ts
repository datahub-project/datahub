import { useTranslation } from 'react-i18next';

import { useEntityData } from '@app/entityV2/shared/EntityContext';

/**
 * Whether the user can create or edit this dataset's data contract, and the tooltip to show when they can't.
 * Privileges are unknown while the entity loads, so this allows editing until they arrive rather than
 * claiming the user has no permission. The server checks the privilege again on save.
 */
export default function useCanEditDataContract(): { canEdit: boolean; noPermissionMessage?: string } {
    const { t } = useTranslation('entity.profile.validations');
    const { entityData, loading } = useEntityData();
    const canEdit = loading || !!entityData?.privileges?.canEditDataContract;
    return { canEdit, noPermissionMessage: canEdit ? undefined : t('contractBuilder.noEditPermission') };
}
