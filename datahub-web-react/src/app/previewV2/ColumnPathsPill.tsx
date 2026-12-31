import { Layout } from '@phosphor-icons/react/dist/csr/Layout';
import React, { useContext } from 'react';

import { LineageTabContext } from '@app/entityV2/shared/tabs/Lineage/LineageTabContext';
import SearchPill, { PILL_DOWNSTREAM_COLUMN_COUNT, PILL_UPSTREAM_COLUMN_COUNT } from '@app/previewV2/SearchPill';
import MatchesContext, { PreviewSection } from '@app/sharedV2/MatchesContext';

import { EntityPath, EntityType, LineageDirection } from '@types';

type Props = {
    paths?: EntityPath[];
    entityType: EntityType;
};

/**
 * Opens the column paths of a column-level impact analysis result. Only datasets have columns, so
 * the pill shows only on them, and only while a column is selected.
 */
export default function ColumnPathsPill({ paths, entityType }: Props) {
    const { lineageDirection, isColumnLevelLineage, selectedColumn } = useContext(LineageTabContext);
    const { setExpandedSection, expandedSection } = useContext(MatchesContext);

    if (!paths?.length || entityType !== EntityType.Dataset || !isColumnLevelLineage || !selectedColumn) {
        return null;
    }

    return (
        <SearchPill
            data-testid="show-column-path-button"
            icon={<Layout />}
            count={paths.length}
            enabled
            active={expandedSection === PreviewSection.COLUMN_PATHS}
            label=""
            countLabelKey={
                lineageDirection === LineageDirection.Downstream
                    ? PILL_DOWNSTREAM_COLUMN_COUNT
                    : PILL_UPSTREAM_COLUMN_COUNT
            }
            onClick={(e) => {
                setExpandedSection(
                    expandedSection === PreviewSection.COLUMN_PATHS ? undefined : PreviewSection.COLUMN_PATHS,
                );
                e.preventDefault();
                e.stopPropagation();
            }}
        />
    );
}
