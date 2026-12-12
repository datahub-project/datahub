import { beforeEach, describe, expect, it, vi } from 'vitest';

import { useUserContext } from '@app/context/useUserContext';
import { useDocumentPermissions } from '@app/document/hooks/useDocumentPermissions';
import { useEntityData } from '@app/entityV2/shared/EntityContext';
import { renderHook } from '@utils/test-utils/renderHook';

import { DocumentSourceType } from '@types';

// Mock the context hooks
vi.mock('@app/context/useUserContext', () => ({
    useUserContext: vi.fn(),
}));

vi.mock('@app/entityV2/shared/EntityContext', () => ({
    useEntityData: vi.fn(),
}));

const makeEntityData = (sourceType: DocumentSourceType | undefined, canEditDescription = true) => ({
    privileges: { canEditDescription, canManageEntity: false },
    info: sourceType ? { source: { sourceType } } : undefined,
});

describe('useDocumentPermissions', () => {
    const mockUseUserContext = vi.mocked(useUserContext);
    const mockUseEntityData = vi.mocked(useEntityData);

    beforeEach(() => {
        vi.clearAllMocks();
    });

    it('should return all permissions as false when no privileges are granted', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: {
                manageDocuments: false,
            },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: false,
                    canManageEntity: false,
                },
            },
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current).toEqual({
            canCreate: false,
            canEditContents: false,
            canEditTitle: false,
            canEditState: false,
            canEditType: false,
            canDelete: false,
            canMove: false,
        });
    });

    it('should allow create without platform-wide document management', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: {
                manageDocuments: false,
                createDocuments: true,
            },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: false,
                    canManageEntity: false,
                },
            },
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canCreate).toBe(true);
        expect(result.current.canDelete).toBe(false);
        expect(result.current.canMove).toBe(false);
    });

    it('should allow editing when user has canEditDescription privilege', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: {
                manageDocuments: false,
            },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: true,
                    canManageEntity: false,
                },
            },
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canEditContents).toBe(true);
        expect(result.current.canEditTitle).toBe(true);
        expect(result.current.canEditState).toBe(true);
        expect(result.current.canEditType).toBe(true);
    });

    it('should allow move but not delete when user only has canManageEntity privilege', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: {
                manageDocuments: false,
            },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: false,
                    canManageEntity: true,
                    canDeleteEntity: false,
                },
            },
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canDelete).toBe(false);
        expect(result.current.canMove).toBe(true);
        expect(result.current.canCreate).toBe(false);
    });

    it('should allow delete without move when user only has canDeleteEntity privilege', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: {
                manageDocuments: false,
            },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: false,
                    canManageEntity: false,
                    canDeleteEntity: true,
                },
            },
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canDelete).toBe(true);
        expect(result.current.canMove).toBe(false);
        expect(result.current.canCreate).toBe(false);
    });

    it('should grant all permissions when user has all privileges', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: {
                manageDocuments: true,
                createDocuments: true,
            },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: true,
                    canManageEntity: true,
                    canDeleteEntity: true,
                },
            },
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current).toEqual({
            canCreate: true,
            canEditContents: true,
            canEditTitle: true,
            canEditState: true,
            canEditType: true,
            canDelete: true,
            canMove: true,
        });
    });

    it('should handle undefined platformPrivileges', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: undefined,
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: false,
                    canManageEntity: false,
                },
            },
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canCreate).toBe(false);
        expect(result.current.canDelete).toBe(false);
        expect(result.current.canMove).toBe(false);
    });

    it('should handle undefined entity privileges', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: {
                manageDocuments: false,
            },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: undefined,
            },
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current).toEqual({
            canCreate: false,
            canEditContents: false,
            canEditTitle: false,
            canEditState: false,
            canEditType: false,
            canDelete: false,
            canMove: false,
        });
    });

    it('should handle missing entityData', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: {
                manageDocuments: true,
                createDocuments: true,
            },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: undefined,
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canCreate).toBe(true);
        expect(result.current.canDelete).toBe(true);
        expect(result.current.canMove).toBe(true);
        expect(result.current.canEditContents).toBe(false);
    });

    it('should memoize results and not recompute unless dependencies change', () => {
        const platformPrivileges = { manageDocuments: true, createDocuments: true };
        const entityData = {
            privileges: {
                canEditDescription: true,
                canManageEntity: true,
            },
        };

        mockUseUserContext.mockReturnValue({
            platformPrivileges,
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData,
        } as any);

        const { result, rerender } = renderHook(() => useDocumentPermissions());

        const firstResult = result.current;

        // Rerender without changing dependencies
        rerender();

        // Should return the same object reference (memoized)
        expect(result.current).toBe(firstResult);
    });

    it('should recompute when platformPrivileges change', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: { manageDocuments: false, createDocuments: false },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: false,
                    canManageEntity: false,
                },
            },
        } as any);

        const { result, rerender } = renderHook(() => useDocumentPermissions());

        expect(result.current.canCreate).toBe(false);

        // Change platformPrivileges
        mockUseUserContext.mockReturnValue({
            platformPrivileges: { manageDocuments: false, createDocuments: true },
        } as any);

        rerender();

        expect(result.current.canCreate).toBe(true);
    });

    it('should lock canEditState and canEditType to false for external documents regardless of privileges', () => {
        mockUseUserContext.mockReturnValue({ platformPrivileges: { manageDocuments: true } } as any);
        mockUseEntityData.mockReturnValue({
            entityData: makeEntityData(DocumentSourceType.External, true),
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canEditState).toBe(false);
        expect(result.current.canEditType).toBe(false);
        // other permissions are unaffected
        expect(result.current.canEditContents).toBe(true);
        expect(result.current.canEditTitle).toBe(true);
    });

    it('should make title, contents, state and type read-only for imported native documents', () => {
        mockUseUserContext.mockReturnValue({ platformPrivileges: { manageDocuments: true } } as any);
        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: { canEditDescription: true, canManageEntity: true, canDeleteEntity: true },
                info: {
                    source: {
                        sourceType: DocumentSourceType.Native,
                        externalUrl: 'https://github.com/acme/handbook/blob/main/a.md',
                        externalId: 'a.md',
                    },
                },
            },
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canEditContents).toBe(false);
        expect(result.current.canEditTitle).toBe(false);
        expect(result.current.canEditState).toBe(false);
        expect(result.current.canEditType).toBe(false);
        // Organising the document in DataHub stays allowed
        expect(result.current.canMove).toBe(true);
        expect(result.current.canDelete).toBe(true);
    });

    it('should allow canEditState and canEditType for native documents with canEditDescription', () => {
        mockUseUserContext.mockReturnValue({ platformPrivileges: { manageDocuments: false } } as any);
        mockUseEntityData.mockReturnValue({
            entityData: makeEntityData(DocumentSourceType.Native, true),
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canEditState).toBe(true);
        expect(result.current.canEditType).toBe(true);
    });

    it('should allow canEditState and canEditType when source is not set (native/no source)', () => {
        mockUseUserContext.mockReturnValue({ platformPrivileges: { manageDocuments: false } } as any);
        mockUseEntityData.mockReturnValue({
            entityData: makeEntityData(undefined, true),
        } as any);

        const { result } = renderHook(() => useDocumentPermissions());

        expect(result.current.canEditState).toBe(true);
        expect(result.current.canEditType).toBe(true);
    });

    it('should allow delete with canDeleteEntity and move with canManageEntity or manageDocuments', () => {
        mockUseUserContext.mockReturnValue({
            platformPrivileges: { manageDocuments: false },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: false,
                    canManageEntity: true,
                    canDeleteEntity: true,
                },
            },
        } as any);

        const { result: result1 } = renderHook(() => useDocumentPermissions());
        expect(result1.current.canDelete).toBe(true);
        expect(result1.current.canMove).toBe(true);

        mockUseUserContext.mockReturnValue({
            platformPrivileges: { manageDocuments: true },
        } as any);

        mockUseEntityData.mockReturnValue({
            entityData: {
                privileges: {
                    canEditDescription: false,
                    canManageEntity: false,
                    canDeleteEntity: false,
                },
            },
        } as any);

        const { result: result2 } = renderHook(() => useDocumentPermissions());
        expect(result2.current.canDelete).toBe(true);
        expect(result2.current.canMove).toBe(true);
    });
});
