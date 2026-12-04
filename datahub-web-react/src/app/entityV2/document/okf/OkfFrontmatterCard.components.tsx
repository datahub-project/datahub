import React from 'react';
import styled from 'styled-components';

import {
    OkfFrontmatterEntry,
    OkfValue,
    formatOkfScalar,
    isInlineOkfValue,
    isPlainObject,
} from '@app/entityV2/document/okf/OkfFrontmatterCard.utils';

const Table = styled.dl<{ $nested?: boolean }>`
    display: grid;
    grid-template-columns: ${(props) => (props.$nested ? 'max-content 1fr' : 'minmax(96px, max-content) 1fr')};
    column-gap: ${(props) => (props.$nested ? '8px' : '16px')};
    row-gap: 6px;
    margin: 0;
    font-size: 13px;
`;

const Key = styled.dt`
    color: ${(props) => props.theme.colors.textSecondary};
    font-family: monospace;
    overflow-wrap: anywhere;
`;

const Value = styled.dd`
    margin: 0;
    color: ${(props) => props.theme.colors.text};
    overflow-wrap: anywhere;
    white-space: pre-wrap;
`;

const List = styled.ul`
    margin: 0;
    padding-left: 18px;
`;

function OkfValueView({ value }: { value: OkfValue }) {
    if (isInlineOkfValue(value)) {
        return <>{formatOkfScalar(value)}</>;
    }
    if (Array.isArray(value)) {
        return (
            <List>
                {value.map((item, index) => (
                    // eslint-disable-next-line react/no-array-index-key -- frontmatter list items have no identity
                    <li key={index}>
                        <OkfValueView value={item} />
                    </li>
                ))}
            </List>
        );
    }
    if (isPlainObject(value)) {
        return (
            <OkfEntriesTable entries={Object.entries(value).map(([key, nested]) => ({ key, value: nested }))} nested />
        );
    }
    return <>{formatOkfScalar(value)}</>;
}

type Props = {
    entries: OkfFrontmatterEntry[];
    nested?: boolean;
    dataTestId?: string;
};

export function OkfEntriesTable({ entries, nested, dataTestId }: Props) {
    return (
        <Table $nested={nested} data-testid={dataTestId}>
            {entries.map(({ key, value }) => (
                <React.Fragment key={key}>
                    <Key>{key}</Key>
                    <Value>
                        <OkfValueView value={value} />
                    </Value>
                </React.Fragment>
            ))}
        </Table>
    );
}
