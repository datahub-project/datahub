import { beforeEach, describe, expect, it, vi } from 'vitest';

import { useRemoveRelationship } from '@app/previewV2/DefaultPreviewCard';
import { renderHook } from '@utils/test-utils/renderHook';

import { EntityType } from '@types';

const closedConfirm = () => ({
    isOpen: false,
    handleClose: () => {},
    handleConfirm: () => {},
    modalTitle: '',
    modalText: '',
});

const mocks = vi.hoisted(() => ({
    pageEntityType: 'APPLICATION' as string,
    isSnapshot: false,
    removeApplication: vi.fn(),
}));

vi.mock('react-i18next', async (importOriginal) => ({
    ...(await importOriginal<typeof import('react-i18next')>()),
    useTranslation: () => ({ t: (key: string) => key }),
}));

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityContext: () => ({ setShouldRefetchEmbeddedListSearch: vi.fn() }),
    useEntityData: () => ({
        urn: 'urn:li:application:parent',
        entityType: mocks.pageEntityType,
        entityData: { versionProperties: { isSnapshot: mocks.isSnapshot } },
    }),
}));

vi.mock('@app/entityV2/shared/SearchCardContext', () => ({
    useSearchCardContext: () => ({ showRemovalFromList: true }),
}));

vi.mock('@app/entityV2/shared/PreviewContext', () => ({
    usePreviewData: () => ({ previewData: { urn: 'urn:li:application:child' } }),
}));

vi.mock('@app/previewV2/utils', async (importOriginal) => ({
    ...(await importOriginal<typeof import('@app/previewV2/utils')>()),
    useRemoveDomainAssets: () => ({ removeDomain: vi.fn(), confirmState: closedConfirm() }),
    useRemoveGlossaryTermAssets: () => ({ removeTerm: vi.fn(), confirmState: closedConfirm() }),
    useRemoveDataProductAssets: () => ({ removeDataProduct: vi.fn(), confirmState: closedConfirm() }),
    useRemoveApplicationAssets: () => ({ removeApplication: mocks.removeApplication, confirmState: closedConfirm() }),
}));

describe('useRemoveRelationship on an Application page', () => {
    beforeEach(() => {
        mocks.pageEntityType = EntityType.Application;
        mocks.isSnapshot = false;
    });

    it('offers removal for an asset assigned to the Application', () => {
        const { result } = renderHook(() => useRemoveRelationship(EntityType.Dataset));
        expect(result.current.removeButtonText).toBe('removeFromApplication');
    });

    it('removes the asset from this Application only, naming it by the page urn', () => {
        const { result } = renderHook(() => useRemoveRelationship(EntityType.Dataset));
        result.current.removeRelationship();
        expect(mocks.removeApplication).toHaveBeenCalledWith('urn:li:application:child', 'urn:li:application:parent');
    });

    it('hides removal for a child Application, which is linked through parentApplication', () => {
        const { result } = renderHook(() => useRemoveRelationship(EntityType.Application));
        expect(result.current.removeButtonText).toBeNull();
    });

    it('hides removal on the page of a version snapshot', () => {
        mocks.isSnapshot = true;
        const { result } = renderHook(() => useRemoveRelationship(EntityType.Dataset));
        expect(result.current.removeButtonText).toBeNull();
    });
});
