import { render, screen } from '@testing-library/react';
import React from 'react';
import { describe, expect, it, vi } from 'vitest';

import { ModuleProvider, useReportModuleHidden } from '@app/homeV3/module/context/ModuleContext';
import { ModuleProps } from '@app/homeV3/module/types';
import RowLayout from '@app/homeV3/templateRow/components/RowLayout';

import { DataHubPageModuleType, EntityType, PageModuleScope, PageTemplateSurfaceType } from '@types';

const templateState = vi.hoisted(() => ({ type: undefined as PageTemplateSurfaceType | undefined }));

vi.mock('@app/homeV3/context/PageTemplateContext', () => ({
    usePageTemplateContext: () => ({ templateType: templateState.type ?? PageTemplateSurfaceType.AssetSummary }),
}));

vi.mock('@app/homeV3/templateRow/components/ModuleDropZone', () => ({
    default: ({ moduleIndex }: { moduleIndex: number }) => (
        <div data-testid="module-drop-zone" data-module-index={moduleIndex} />
    ),
}));

vi.mock('@app/homeV3/template/components/AddModuleButton', () => ({
    default: ({ rowSide, moduleIndex }: { rowSide: string; moduleIndex?: number }) => (
        <div data-testid={`add-module-${rowSide}`} data-module-index={moduleIndex} />
    ),
}));

// Stands in for the MCP module, which is hidden up front while MCP is off: modules named "skip..."
vi.mock('@app/homeV3/templateRow/hooks/useIsModuleHidden', () => ({
    useIsModuleHidden: () => (module: { properties: { name: string } }) => module.properties.name.startsWith('skip'),
}));

vi.mock('@app/sharedV2/reloadableContext/hooks/useReloadableContext', () => ({
    useReloadableContext: () => ({ shouldBeReloaded: () => false, markAsReloaded: () => {} }),
}));

// Modules whose name starts with "hidden" render nothing and report themselves hidden
function FakeModule({ module }: ModuleProps) {
    const isHidden = module.properties.name.startsWith('hidden');
    useReportModuleHidden(isHidden);
    return isHidden ? null : <div data-testid="visible-module" />;
}

vi.mock('@app/homeV3/module/Module', () => ({
    default: ({ onHiddenChange, ...props }: ModuleProps & { onHiddenChange: (isHidden: boolean) => void }) => (
        <ModuleProvider {...props} onHiddenChange={onHiddenChange}>
            <FakeModule {...props} />
        </ModuleProvider>
    ),
}));

function buildModulePositions(names: string[]) {
    return names.map((name, moduleIndex) => ({
        module: {
            urn: `urn:li:dataHubPageModule:${name}`,
            type: EntityType.DatahubPageModule,
            properties: {
                name,
                type: DataHubPageModuleType.OutputPorts,
                visibility: { scope: PageModuleScope.Global },
                params: {},
            },
        },
        position: { rowIndex: 0, moduleIndex, numberOfModulesInRow: names.length },
        key: `${name}-${moduleIndex}`,
    }));
}

describe('RowLayout', () => {
    it('collapses the row when every module in it is hidden', () => {
        render(
            <RowLayout
                rowIndex={0}
                modulePositions={buildModulePositions(['hidden-a', 'hidden-b'])}
                shouldDisableDropZones={false}
                isSmallRow={false}
            />,
        );

        expect(screen.getByTestId('template-row-0')).not.toBeVisible();
    });

    it('keeps the row visible when at least one module renders', () => {
        render(
            <RowLayout
                rowIndex={0}
                modulePositions={buildModulePositions(['hidden-a', 'visible-b'])}
                shouldDisableDropZones={false}
                isSmallRow={false}
            />,
        );

        expect(screen.getByTestId('template-row-0')).toBeVisible();
        expect(screen.getByTestId('visible-module')).toBeInTheDocument();
    });

    it('skips a module hidden up front and drops next to it after it', () => {
        render(
            <RowLayout
                rowIndex={0}
                modulePositions={buildModulePositions(['a', 'skip-mcp', 'b'])}
                shouldDisableDropZones={false}
                isSmallRow={false}
            />,
        );

        expect(screen.getAllByTestId('visible-module')).toHaveLength(2);
        const zones = screen.getAllByTestId('module-drop-zone').map((zone) => zone.dataset.moduleIndex);
        expect(zones).toEqual(['0', '2', '3']);
    });

    it('keeps a hidden first module at the start of the row', () => {
        render(
            <RowLayout
                rowIndex={0}
                modulePositions={buildModulePositions(['skip-mcp', 'a'])}
                shouldDisableDropZones={false}
                isSmallRow={false}
            />,
        );

        const zones = screen.getAllByTestId('module-drop-zone').map((zone) => zone.dataset.moduleIndex);
        expect(zones).toEqual(['1', '2']);
    });

    it("adds on the row's left after a hidden first module", () => {
        templateState.type = PageTemplateSurfaceType.HomePage;
        render(
            <RowLayout
                rowIndex={0}
                modulePositions={buildModulePositions(['skip-mcp', 'a'])}
                shouldDisableDropZones={false}
                isSmallRow={false}
            />,
        );
        templateState.type = undefined;

        expect(screen.getByTestId('add-module-left').dataset.moduleIndex).toBe('1');
    });
});
