import { borders, radius } from '@components';
import React, { useCallback, useMemo, useState } from 'react';
import { useHistory } from 'react-router-dom';
import styled from 'styled-components';

import { MFEMount, useSlotPrincipal } from '@app/mfeframework/MFEConfigurableContainer';
import { MFEConfig } from '@app/mfeframework/mfeConfigLoader';
import { buildSlotContext } from '@app/mfeframework/slots/slotContextBuilders';
import { useResolveSlot } from '@app/mfeframework/slots/useResolveSlot';

// Lines up with the module rows, whose side add-module buttons take 42px on each side.
const TilesWrapper = styled.div`
    display: flex;
    flex-direction: column;
    gap: 8px;
    margin: 0 42px;
`;

// Styled like a home page module so a tile sits naturally above the modules.
const Tile = styled.div`
    background: ${(props) => props.theme.colors.bg};
    border: ${borders['1px']} ${(props) => props.theme.colors.border};
    border-radius: ${radius.lg};
    box-shadow: ${(props) => props.theme.colors.shadowXs};
    overflow: hidden;
`;

type TileEntryProps = {
    config: MFEConfig;
    onError: (id: string) => void;
};

/** One `home.tile` MFE. No minimum height: the tile takes the height of what it renders. */
export const HomeTileEntry = ({ config, onError }: TileEntryProps) => {
    const history = useHistory();
    const principal = useSlotPrincipal();
    const navigate = useCallback((path: string) => history.push(path), [history]);
    const ctx = useMemo(() => buildSlotContext(config, { principal, navigate }), [config, principal, navigate]);
    const handleError = useCallback(() => onError(config.id), [config.id, onError]);

    if (!ctx) return null;
    return (
        <Tile data-testid="mfe-home-tile">
            <MFEMount config={config} ctx={ctx} minHeight={0} onError={handleError} />
        </Tile>
    );
};

/** `home.tile` MFEs: module-styled tiles, two modules wide, above the home page modules. */
const HomeTiles = () => {
    const configs = useResolveSlot('home.tile');
    const [failedIds, setFailedIds] = useState<string[]>([]);
    const onEntryError = useCallback(
        (id: string) => setFailedIds((ids) => (ids.includes(id) ? ids : [...ids, id])),
        [],
    );
    // A tile whose remote fails is left out rather than showing an error panel on the home page.
    const entries = configs.filter((config) => !failedIds.includes(config.id));
    if (!entries.length) return null;
    return (
        <TilesWrapper data-testid="home-tiles">
            {entries.map((config) => (
                <HomeTileEntry key={config.id} config={config} onError={onEntryError} />
            ))}
        </TilesWrapper>
    );
};

export default HomeTiles;
