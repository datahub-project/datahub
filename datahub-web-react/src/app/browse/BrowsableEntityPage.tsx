import * as React from 'react';
import styled from 'styled-components';

import { LegacyBrowsePath } from '@app/browse/LegacyBrowsePath';

import { useGetBrowsePathsQuery } from '@graphql/browse.generated';
import { EntityType } from '@types';

// Keeps the browse path pinned below the 60px header while the page scrolls.
const StickyHeader = styled.div`
    position: sticky;
    top: 60px;
    z-index: 10;
`;

interface Props {
    urn: string;
    type: EntityType;
    children: React.ReactNode;
    lineageSupported?: boolean;
    isBrowsable?: boolean;
}

/**
 * A entity-details page that includes a search header & entity browse path view
 */
export const BrowsableEntityPage = ({
    urn: _urn,
    type: _type,
    children: _children,
    lineageSupported,
    isBrowsable,
}: Props) => {
    const { data } = useGetBrowsePathsQuery({
        variables: { input: { urn: _urn, type: _type } },
        fetchPolicy: 'cache-first',
    });

    return (
        <>
            {data && data.browsePaths && data.browsePaths.length > 0 && (
                <StickyHeader>
                    <LegacyBrowsePath
                        type={_type}
                        path={data.browsePaths[0].path}
                        lineageSupported={lineageSupported}
                        isProfilePage
                        isBrowsable={isBrowsable}
                    />
                </StickyHeader>
            )}
            {_children}
        </>
    );
};
