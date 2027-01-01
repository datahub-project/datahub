import { Checkbox, Icon, Text, Tooltip, spacing } from '@components';
import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { CaretRight } from '@phosphor-icons/react/dist/csr/CaretRight';
import { Folder } from '@phosphor-icons/react/dist/csr/Folder';
import { FolderOpen } from '@phosphor-icons/react/dist/csr/FolderOpen';
import React, { useEffect, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { BrowseConfig } from '@app/ingestV2/source/builder/RecipeForm/common';
import {
    TickState,
    TreeNode,
    TreeRow,
} from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/utils';

const INDENT_PX = 20;
const ROW_ID_PREFIX = 'browse-item-';
const ARIA_CHECKED = { ticked: true, included: true, partial: 'mixed', unticked: false } as const;

const Tree = styled.div`
    max-height: 360px;
    overflow-y: auto;
    outline: none;
`;

const Row = styled.div<{ $level: number; $isActive: boolean; $isDisabled: boolean }>`
    display: flex;
    align-items: center;
    gap: ${spacing.xsm};
    min-height: 32px;
    padding: 0 ${spacing.xsm} 0 ${({ $level }) => ($level - 1) * INDENT_PX}px;
    border-radius: 6px;
    cursor: ${({ $isDisabled }) => ($isDisabled ? 'default' : 'pointer')};

    &:hover {
        background: ${({ theme }) => theme.colors.bgHover};
    }

    ${Tree}:focus-visible & {
        box-shadow: ${({ $isActive, theme }) => ($isActive ? `inset 0 0 0 2px ${theme.colors.borderBrand}` : 'none')};
    }
`;

const Caret = styled.span`
    display: flex;
    align-items: center;
    justify-content: center;
    flex-shrink: 0;
    width: 24px;
    height: 24px;
`;

const Name = styled.div`
    min-width: 0;
    flex: 1;
    overflow-wrap: anywhere;
`;

interface Props {
    label: string;
    rows: TreeRow[];
    types: BrowseConfig['types'];
    tickStates: Map<string, TickState>;
    isExpanded: (id: string) => boolean;
    // Left out while every row has to stay open, as in search results.
    onExpandToggle?: (id: string) => void;
    onTickToggle: (node: TreeNode) => void;
}

/** A tree of checkboxes, rendered as flat rows that carry their level. */
export function BrowseTree({ label, rows, types, tickStates, isExpanded, onExpandToggle, onTickToggle }: Props) {
    const { t } = useTranslation('ingestion.sourceBuilder');
    const activeRowRef = useRef<HTMLDivElement>(null);
    const [activeId, setActiveId] = useState<string>();

    // The active row can disappear when a parent is closed or the search changes.
    const activeIndex = Math.max(
        rows.findIndex((row) => row.node.item.id === activeId),
        0,
    );
    const activeRow = rows[activeIndex];

    useEffect(() => {
        if (activeId) activeRowRef.current?.scrollIntoView?.({ block: 'nearest' });
    }, [activeId]);

    const tick = (node: TreeNode) => {
        if (tickStates.get(node.item.id) !== 'included') onTickToggle(node);
    };

    const onKeyDown = (event: React.KeyboardEvent) => {
        if (!activeRow) return;
        const { node, parentId } = activeRow;
        const isOpen = isExpanded(node.item.id);
        const moveTo = (index: number) => setActiveId(rows[index]?.node.item.id ?? node.item.id);
        const actions: Record<string, () => void> = {
            ArrowDown: () => moveTo(activeIndex + 1),
            ArrowUp: () => moveTo(activeIndex - 1),
            Home: () => moveTo(0),
            End: () => moveTo(rows.length - 1),
            ArrowRight: () => {
                if (!node.children.length) return;
                if (isOpen) moveTo(activeIndex + 1);
                else onExpandToggle?.(node.item.id);
            },
            ArrowLeft: () => {
                if (node.children.length && isOpen && onExpandToggle) onExpandToggle(node.item.id);
                else if (parentId) setActiveId(parentId);
            },
            ' ': () => tick(node),
            Enter: () => tick(node),
        };
        const action = actions[event.key];
        if (!action) return;
        event.preventDefault();
        action();
    };

    return (
        <Tree
            role="tree"
            aria-label={label}
            aria-multiselectable
            aria-activedescendant={activeRow && `${ROW_ID_PREFIX}${activeRow.node.item.id}`}
            tabIndex={0}
            onKeyDown={onKeyDown}
        >
            {rows.map(({ node, level, position, siblings }) => {
                const { item, children } = node;
                const isActive = node === activeRow?.node;
                const isOpen = children.length > 0 && isExpanded(item.id);
                const tickState = tickStates.get(item.id) ?? 'unticked';
                const isIncluded = tickState === 'included';
                const type = types?.[item.type];
                return (
                    <Row
                        key={item.id}
                        id={`${ROW_ID_PREFIX}${item.id}`}
                        ref={isActive ? activeRowRef : undefined}
                        role="treeitem"
                        aria-label={type ? `${item.name}, ${type.label}` : item.name}
                        aria-level={level}
                        aria-posinset={position}
                        aria-setsize={siblings}
                        aria-expanded={children.length ? isOpen : undefined}
                        aria-checked={ARIA_CHECKED[tickState]}
                        aria-disabled={isIncluded}
                        $level={level}
                        $isActive={isActive}
                        $isDisabled={isIncluded}
                        onClick={() => {
                            setActiveId(item.id);
                            tick(node);
                        }}
                        data-testid={`browse-item-${item.id}`}
                    >
                        <Caret
                            onClick={(event) => {
                                if (!children.length || !onExpandToggle) return;
                                event.stopPropagation();
                                setActiveId(item.id);
                                onExpandToggle(item.id);
                            }}
                            data-testid={`browse-expand-${item.id}`}
                        >
                            {children.length > 0 && onExpandToggle && (
                                <Icon icon={isOpen ? CaretDown : CaretRight} size="md" color="icon" />
                            )}
                        </Caret>
                        <Tooltip title={isIncluded ? t('multiStep.browse.included') : undefined}>
                            <span aria-hidden>
                                <Checkbox
                                    isChecked={tickState === 'ticked' || isIncluded}
                                    isIntermediate={tickState === 'partial'}
                                    isDisabled={isIncluded}
                                    onCheckboxChange={() => tick(node)}
                                    size="sm"
                                    tabIndex={-1}
                                />
                            </span>
                        </Tooltip>
                        <Icon
                            icon={type?.icon ?? (isOpen ? FolderOpen : Folder)}
                            size="2xl"
                            color="icon"
                            weight="fill"
                        />
                        <Name>
                            <Text>{item.name}</Text>
                        </Name>
                        {type && (
                            <Text size="sm" color="textSecondary">
                                {type.label}
                            </Text>
                        )}
                    </Row>
                );
            })}
        </Tree>
    );
}
