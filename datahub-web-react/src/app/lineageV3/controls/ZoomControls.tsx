import { Button } from '@components';
import { MagnifyingGlassMinus } from '@phosphor-icons/react/dist/csr/MagnifyingGlassMinus';
import { MagnifyingGlassPlus } from '@phosphor-icons/react/dist/csr/MagnifyingGlassPlus';
import React from 'react';
import { Panel, useReactFlow } from 'reactflow';
import styled from 'styled-components';

import { TRANSITION_DURATION_MS } from '@app/lineageV3/common';
import { LINEAGE_CONTROL_ICON_SIZE, LINEAGE_CONTROL_ICON_WEIGHT } from '@app/lineageV3/controls/constants';

const ZoomButtons = styled.div`
    display: flex;
    flex-direction: column;
    gap: 8px;
    margin-bottom: 8px;
`;

const ZoomControls: React.FC = () => {
    const { zoomIn, zoomOut } = useReactFlow();

    return (
        <Panel position="bottom-left">
            <ZoomButtons>
                <Button
                    variant="outline"
                    color="gray"
                    tabIndex={-1}
                    icon={{
                        icon: MagnifyingGlassPlus,
                        size: LINEAGE_CONTROL_ICON_SIZE,
                        weight: LINEAGE_CONTROL_ICON_WEIGHT,
                    }}
                    onClick={() => zoomIn({ duration: TRANSITION_DURATION_MS })}
                />
                <Button
                    variant="outline"
                    color="gray"
                    tabIndex={-1}
                    icon={{
                        icon: MagnifyingGlassMinus,
                        size: LINEAGE_CONTROL_ICON_SIZE,
                        weight: LINEAGE_CONTROL_ICON_WEIGHT,
                    }}
                    onClick={() => zoomOut({ duration: TRANSITION_DURATION_MS })}
                />
            </ZoomButtons>
        </Panel>
    );
};

export default ZoomControls;
