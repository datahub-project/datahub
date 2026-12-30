import useCanEditDataContract from '@app/entityV2/shared/tabs/Dataset/Validations/contract/useCanEditDataContract';
import { renderHook } from '@utils/test-utils/renderHook';

const entityState = vi.hoisted(() => ({
    loading: false,
    entityData: null as { privileges: { canEditDataContract: boolean } } | null,
}));

vi.mock('@app/entityV2/shared/EntityContext', async (importOriginal) => ({
    ...(await importOriginal<object>()),
    useEntityData: () => entityState,
}));

function canEditWith(loading: boolean, canEditDataContract?: boolean) {
    entityState.loading = loading;
    entityState.entityData = canEditDataContract === undefined ? null : { privileges: { canEditDataContract } };
    return renderHook(() => useCanEditDataContract()).result.current;
}

describe('useCanEditDataContract', () => {
    it('allows editing with the privilege', () => {
        expect(canEditWith(false, true)).toEqual({ canEdit: true, noPermissionMessage: undefined });
    });

    it('denies editing without the privilege and explains why', () => {
        const result = canEditWith(false, false);
        expect(result.canEdit).toBe(false);
        expect(result.noPermissionMessage).toBeTruthy();
    });

    it('does not deny editing while the entity is still loading', () => {
        expect(canEditWith(true)).toEqual({ canEdit: true, noPermissionMessage: undefined });
    });
});
