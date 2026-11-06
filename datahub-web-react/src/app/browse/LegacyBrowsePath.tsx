import { Breadcrumb, Button } from '@components';
import { Eye } from '@phosphor-icons/react/dist/csr/Eye';
import { GitFork } from '@phosphor-icons/react/dist/csr/GitFork';
import React from 'react';
import { useHistory, useLocation } from 'react-router-dom';
import styled from 'styled-components';

import { navigateToLineageUrl } from '@app/lineageV3/utils/navigateToLineageUrl';
import useIsLineageMode from '@app/lineageV3/utils/useIsLineageMode';
import { useEntityRegistry } from '@app/useEntityRegistry';
import { PageRoutes } from '@conf/Global';

import { EntityType } from '@types';

interface Props {
    type: EntityType;
    path: Array<string>;
    lineageSupported?: boolean;
    isProfilePage?: boolean;
    isBrowsable?: boolean;
}

const LineageIconGroup = styled.div`
    display: flex;
    gap: 4px;
`;

const BrowseRow = styled.div`
    padding: 10px 100px;
    border-bottom: 1px solid ${(props) => props.theme.colors.border};
    background-color: ${(props) => props.theme.colors.bg};
    display: flex;
    justify-content: space-between;
`;

/**
 * Responsible for rendering a clickable browse path view.
 */
export const LegacyBrowsePath = ({ type, path, lineageSupported, isProfilePage, isBrowsable }: Props) => {
    const entityRegistry = useEntityRegistry();
    const history = useHistory();
    const location = useLocation();
    const isLineageMode = useIsLineageMode();

    const createPartialPath = (parts: Array<string>) => {
        return parts.join('/');
    };

    const baseBrowsePath = `${PageRoutes.BROWSE}/${entityRegistry.getPathName(type)}`;

    const pathCrumbs = path.map((part, index) => ({
        key: `${index}-${part}`,
        label: part,
        href:
            (isProfilePage && index === path.length - 1) || !isBrowsable
                ? '#'
                : `${baseBrowsePath}/${createPartialPath(path.slice(0, index + 1))}`,
    }));

    return (
        <BrowseRow>
            <Breadcrumb
                items={[
                    {
                        key: 'collection',
                        label: entityRegistry.getCollectionName(type),
                        href: isBrowsable ? baseBrowsePath : '#',
                    },
                    ...pathCrumbs,
                ]}
            />
            {lineageSupported && (
                <LineageIconGroup>
                    <Button
                        variant="text"
                        isCircle
                        isActive={!isLineageMode}
                        icon={{ icon: Eye, size: '2xl' }}
                        onClick={() => navigateToLineageUrl({ location, history, isLineageMode: false })}
                    />
                    <Button
                        variant="text"
                        isCircle
                        isActive={isLineageMode}
                        icon={{ icon: GitFork, size: '2xl', rotate: '90' }}
                        onClick={() => navigateToLineageUrl({ location, history, isLineageMode: true })}
                    />
                </LineageIconGroup>
            )}
        </BrowseRow>
    );
};
