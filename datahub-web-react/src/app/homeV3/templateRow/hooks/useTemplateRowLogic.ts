import { useMemo } from 'react';

import { isModuleRenderedSmall } from '@app/homeV3/context/hooks/utils/moduleOperationsUtils';
import { ModulePositionInput } from '@app/homeV3/template/types';
import { useDragRowContext } from '@app/homeV3/templateRow/hooks/useDragRowContext';
import { useIsModuleHidden } from '@app/homeV3/templateRow/hooks/useIsModuleHidden';
import { WrappedRow } from '@app/homeV3/templateRow/types';

interface ModulePosition {
    module: WrappedRow['modules'][0];
    position: ModulePositionInput;
    key: string;
}

export function useTemplateRowLogic(row: WrappedRow, rowIndex: number) {
    const maxModulesPerRow = 3;
    const currentModuleCount = row.modules.length;
    const isRowFull = currentModuleCount >= maxModulesPerRow;

    // Check if we're dragging from this same row
    const isDraggingFromSameRow = useDragRowContext(rowIndex);

    // Calculate whether drop zones should be disabled
    const shouldDisableDropZones = useMemo(
        () => isRowFull && !isDraggingFromSameRow,
        [isRowFull, isDraggingFromSameRow],
    );

    const isModuleHidden = useIsModuleHidden();
    // Modules hidden up front (Connect AI Tools while MCP is off) take no space, so the others are
    // sized for the modules actually shown. Each keeps its stored moduleIndex.
    const visibleModules = useMemo(
        () => row.modules.filter((module) => !isModuleHidden(module)),
        [row.modules, isModuleHidden],
    );

    // Generate module positions with all necessary data
    const modulePositions = useMemo(
        (): ModulePosition[] =>
            row.modules.map((module, moduleIndex) => ({
                module,
                position: {
                    rowIndex,
                    rowSide: moduleIndex === 0 ? 'left' : 'right',
                    moduleIndex,
                    numberOfModulesInRow: Math.max(visibleModules.length, 1),
                } as ModulePositionInput,
                key: `${module.urn}-${moduleIndex}`,
            })),
        [row.modules, rowIndex, visibleModules.length],
    );

    const isSmallRow = useMemo(
        () => (visibleModules.length > 0 ? isModuleRenderedSmall(visibleModules[0]) : null),
        [visibleModules],
    );

    return {
        // Row state
        isRowFull,
        currentModuleCount,
        maxModulesPerRow,
        isSmallRow,

        // Drag state
        isDraggingFromSameRow,
        shouldDisableDropZones,

        // Module data
        modulePositions,
    };
}
