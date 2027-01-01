import React from 'react';
import { Trans, useTranslation } from 'react-i18next';
import { Link, useHistory } from 'react-router-dom';
import styled, { css } from 'styled-components';

import { SchemaFieldParentName, getSchemaFieldFullPath } from '@app/entityV2/schemaField/utils';
import { EntityTabPath } from '@app/entityV2/shared/constants';
import { useEntityRegistry } from '@app/useEntityRegistry';

import { EntityType } from '@types';

const Line = styled.div`
    color: ${(props) => props.theme.colors.textSecondary};
    font-size: 12px;
    font-weight: 400;
    line-height: 16px;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
`;

const linkStyle = css<{ $bold?: boolean }>`
    color: inherit;
    font-weight: ${(props) => (props.$bold ? 600 : 400)};
    text-decoration: underline;
    text-decoration-style: dotted;
    text-underline-offset: 2px;
    cursor: pointer;

    &:hover {
        color: ${(props) => props.theme.colors.textHover};
        text-decoration-style: solid;
    }
`;

const ParentLink = styled(Link)<{ $bold?: boolean }>`
    ${linkStyle}
`;

const ParentButton = styled.span<{ $bold?: boolean }>`
    ${linkStyle}
`;

type Props = {
    /** The column as shown: its downgraded field path. */
    fieldPath: string;
    /** The schema's own field path (v2-encoded for nested fields), which the Columns tab matches `highlightedPath` on. */
    rawFieldPath?: string | null;
    parent: SchemaFieldParentName | undefined;
    /**
     * `autocomplete`: the search bar row is itself a link, so the dataset title and field spec navigate on click
     * instead of rendering a nested anchor.
     */
    surface?: 'card' | 'autocomplete';
};

/**
 * The line under a column result's name: `of <dataset title> (<full field spec>)`. Both parts link to the
 * dataset's Columns tab with this column highlighted.
 */
export default function SchemaFieldParentLine({ fieldPath, rawFieldPath, parent, surface = 'card' }: Props) {
    const { t } = useTranslation('search');
    const entityRegistry = useEntityRegistry();
    const history = useHistory();
    const parentUrn = parent?.urn;
    const fullPath = getSchemaFieldFullPath(fieldPath, parent);

    if (!parentUrn) {
        return (
            <Line title={fullPath} data-testid="entity-title-second-line">
                {fullPath}
            </Line>
        );
    }

    // Datasets are the usual parent, and the only one some queries fetch a type for.
    const parentType = parent?.type ?? EntityType.Dataset;
    const datasetTitle = entityRegistry.getDisplayName(parentType, parent);
    const columnsUrl = `${entityRegistry.getEntityUrl(parentType, parentUrn)}/${
        EntityTabPath.COLUMNS
    }?highlightedPath=${encodeURIComponent(rawFieldPath || fieldPath)}`;

    const go = (e: React.SyntheticEvent) => {
        e.preventDefault();
        e.stopPropagation();
        history.push(columnsUrl);
    };
    // Only a dataset has a Columns tab to open the column on; any other parent is named without a link.
    const hasColumnsTab = parentType === EntityType.Dataset;
    // Trans fills in the children: the dataset title and the field spec.
    const link = (testId: string, bold: boolean) => {
        if (!hasColumnsTab) return <span data-testid={testId} />;
        return surface === 'autocomplete' ? (
            <ParentButton
                role="link"
                tabIndex={0}
                $bold={bold}
                data-testid={testId}
                onClick={go}
                onKeyDown={(e) => e.key === 'Enter' && go(e)}
            />
        ) : (
            // Without this the click also reaches the card, which may select or navigate on its own.
            <ParentLink to={columnsUrl} $bold={bold} data-testid={testId} onClick={(e) => e.stopPropagation()} />
        );
    };

    return (
        <Line title={fullPath} data-testid="entity-title-second-line">
            <Trans
                t={t}
                i18nKey="results.schemaFieldParent"
                values={{ datasetTitle, fullPath }}
                components={{
                    parent: link('schema-field-parent-link', true),
                    path: link('schema-field-path-link', false),
                }}
            />
        </Line>
    );
}
