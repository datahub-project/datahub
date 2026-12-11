import { ActionsBar, Button, Tooltip } from '@components';
import { ArrowCounterClockwise } from '@phosphor-icons/react/dist/csr/ArrowCounterClockwise';
import { ArrowsIn } from '@phosphor-icons/react/dist/csr/ArrowsIn';
import { ArrowsOut } from '@phosphor-icons/react/dist/csr/ArrowsOut';
import { Camera } from '@phosphor-icons/react/dist/csr/Camera';
import { House } from '@phosphor-icons/react/dist/csr/House';
import { MagnifyingGlassMinus } from '@phosphor-icons/react/dist/csr/MagnifyingGlassMinus';
import { MagnifyingGlassPlus } from '@phosphor-icons/react/dist/csr/MagnifyingGlassPlus';
import React, { useCallback, useContext } from 'react';
import { useTranslation } from 'react-i18next';
import { useReactFlow } from 'reactflow';

import type { IconProps } from '@components/components/Icon/types';

import { LineageNodesContext, TRANSITION_DURATION_MS } from '@app/lineageV3/common';
import useDownloadLineageScreenshot from '@app/lineageV3/controls/useDownloadLineageScreenshot';
import TabFullsizedContext from '@app/sharedV2/TabFullsizedContext';

type ViewControl = { key: string; icon: IconProps['icon']; label: string; onClick: () => void };

/** Moving around the graph: home, redraw, zoom, fullscreen and screenshot, together in one group. */
export default function LineageViewControls() {
    const { t } = useTranslation('lineage');
    const { rootUrn, setDisplayVersion, setCollapseColumnsVersion } = useContext(LineageNodesContext);
    const { isTabFullsize, setTabFullsize } = useContext(TabFullsizedContext);
    const { fitView, setNodes, zoomIn, zoomOut } = useReactFlow();
    const downloadScreenshot = useDownloadLineageScreenshot();

    // Clear manual drag flags so the recompute re-lays-out every node from scratch, collapse
    // columns so nodes are back at their default size, then bump the display version to trigger
    // that recompute.
    const onRedraw = useCallback(() => {
        setNodes((nodes) => nodes.map((n) => ({ ...n, data: { ...n.data, dragged: false } })));
        setCollapseColumnsVersion((version) => version + 1);
        setDisplayVersion(([version, urns]) => [version + 1, urns]);
    }, [setNodes, setCollapseColumnsVersion, setDisplayVersion]);

    const controls: ViewControl[] = [
        {
            key: 'home',
            icon: House,
            label: t('controls.focusOnHome.label'),
            onClick: () => fitView({ duration: 1000, nodes: [{ id: rootUrn }], maxZoom: 1 }),
        },
        { key: 'redraw', icon: ArrowCounterClockwise, label: t('controls.redraw.label'), onClick: onRedraw },
        {
            key: 'zoom-out',
            icon: MagnifyingGlassMinus,
            label: t('controls.zoomOut.label'),
            onClick: () => zoomOut({ duration: TRANSITION_DURATION_MS }),
        },
        {
            key: 'zoom-in',
            icon: MagnifyingGlassPlus,
            label: t('controls.zoomIn.label'),
            onClick: () => zoomIn({ duration: TRANSITION_DURATION_MS }),
        },
        ...(setTabFullsize
            ? [
                  {
                      key: 'fullscreen',
                      icon: isTabFullsize ? ArrowsIn : ArrowsOut,
                      label: isTabFullsize ? t('controls.contractView.label') : t('controls.expandView.label'),
                      onClick: () => setTabFullsize((v) => !v),
                  },
              ]
            : []),
        {
            key: 'screenshot',
            icon: Camera,
            label: t('controls.screenshotButton.label'),
            onClick: downloadScreenshot,
        },
    ];

    return (
        <ActionsBar dataTestId="lineage-view-controls" align="start">
            {controls.map(({ key, icon, label, onClick }) => (
                <Tooltip key={key} title={label} placement="top" showArrow={false}>
                    <Button
                        variant="text"
                        color="gray"
                        size="md"
                        icon={{ icon }}
                        aria-label={label}
                        data-testid={`lineage-view-${key}`}
                        onClick={onClick}
                    />
                </Tooltip>
            ))}
        </ActionsBar>
    );
}
