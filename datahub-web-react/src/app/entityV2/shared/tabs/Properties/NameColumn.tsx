import { MatchText, Text, Tooltip } from '@components';
import React from 'react';
import styled, { useTheme } from 'styled-components';

import StructuredPropertyTooltip from '@app/entityV2/shared/tabs/Properties/StructuredPropertyTooltip';
import { PropertyRow } from '@app/entityV2/shared/tabs/Properties/types';

const MIN_CONTENT = 'min-content' as const;

const ParentNameText = styled(Text)`
    word-wrap: break-word;
    padding-left: 4px;
    display: flex;
    align-items: center;
`;

const ChildNameText = styled(Text)`
    align-self: stretch;
    word-wrap: break-word;
    display: block;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    max-width: 100%;
    min-width: 0;
`;

const NameLabelWrapper = styled.span`
    display: inline-flex;
    align-items: center;
    flex-wrap: wrap;
    max-width: 80%;
`;

interface Props {
    propertyRow: PropertyRow;
    filterText?: string;
}

export default function NameColumn({ propertyRow, filterText }: Props) {
    const theme = useTheme();
    const { structuredProperty } = propertyRow;

    return (
        <>
            {propertyRow.children ? (
                <NameLabelWrapper>
                    <ParentNameText type="span" weight="semiBold" color="text" lineHeight="sm">
                        <MatchText
                            type="span"
                            size="inherit"
                            text={propertyRow.displayName}
                            highlight={filterText || ''}
                        />
                    </ParentNameText>
                    {propertyRow.childrenCount ? (
                        <Text type="span" size="sm" color="text">
                            &nbsp;({propertyRow.childrenCount})
                        </Text>
                    ) : (
                        <span />
                    )}
                </NameLabelWrapper>
            ) : (
                <NameLabelWrapper>
                    <Tooltip
                        color={theme.colors.bgTooltip}
                        placement="topRight"
                        overlayStyle={{ minWidth: MIN_CONTENT }}
                        title={structuredProperty ? <StructuredPropertyTooltip propertyRow={propertyRow} /> : ''}
                    >
                        <ChildNameText type="span" size="sm" weight="medium" color="text">
                            <MatchText
                                type="span"
                                size="inherit"
                                text={propertyRow.displayName}
                                highlight={filterText || ''}
                            />
                        </ChildNameText>
                    </Tooltip>
                </NameLabelWrapper>
            )}
        </>
    );
}
