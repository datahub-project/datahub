import { Text, spacing } from '@components';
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
    display: flex;
    flex-direction: column;
    gap: ${(props) => (props.$nested ? spacing.none : spacing.xsm)};
    margin: 0;
    ${(props) => props.$nested && `padding-left: ${spacing.sm}; border-left: 1px solid ${props.theme.colors.border};`}
`;

// Each row wraps on its own: when the card is too narrow for key and value side by side, the value
// drops below its key instead of being squeezed into a thin column.
const Row = styled.div<{ $nested?: boolean }>`
    display: flex;
    flex-wrap: wrap;
    align-items: flex-start;
    column-gap: ${(props) => (props.$nested ? spacing.md : spacing.lg)};
`;

const Key = styled.dt<{ $nested?: boolean }>`
    flex: ${(props) => (props.$nested ? '0 0 auto' : '0 0 112px')};
    min-width: ${(props) => (props.$nested ? '64px' : '0')};
    overflow-wrap: break-word;
`;

const Value = styled.dd<{ $nested?: boolean }>`
    flex: ${(props) => (props.$nested ? '1 1 120px' : '1 1 180px')};
    min-width: 0;
    margin: 0;
    overflow-wrap: break-word;
    white-space: pre-wrap;
`;

const List = styled.ul`
    margin: 0;
    padding-left: ${spacing.md};
`;

function OkfValueView({ value }: { value: OkfValue }) {
    if (isInlineOkfValue(value)) {
        return (
            <Text type="span" size="md" color="text">
                {formatOkfScalar(value)}
            </Text>
        );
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
    return (
        <Text type="span" size="md" color="text">
            {formatOkfScalar(value)}
        </Text>
    );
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
                <Row key={key} $nested={nested}>
                    <Key $nested={nested}>
                        <Text type="span" size="md" color={nested ? 'textTertiary' : 'textSecondary'}>
                            {key}
                        </Text>
                    </Key>
                    <Value $nested={nested}>
                        <OkfValueView value={value} />
                    </Value>
                </Row>
            ))}
        </Table>
    );
}
