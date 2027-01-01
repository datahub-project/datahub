import { Alert, Loader, Modal, SearchBar, Text, spacing } from '@components';
import React, { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { ModalButton } from '@components/components/Modal/Modal';

import { BrowseConfig } from '@app/ingestV2/source/builder/RecipeForm/common';
import { BrowseTree } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/BrowseTree';
import { ProbeState } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/useProbe';
import {
    BrowseItem,
    buildTree,
    filterTree,
    getInitiallyExpandedIds,
    getRows,
    getTickStates,
    toggleNode,
} from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/utils';

const DEFAULT_EXECUTOR_ID = 'default';
const MIN_ITEMS_FOR_SEARCH = 10;
const NO_ITEMS: BrowseItem[] = [];

const Content = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.sm};
`;

interface Props {
    state: ProbeState;
    browse: BrowseConfig;
    // Whether picking an item also covers what is inside it.
    includesChildren: boolean;
    executorId?: string | null;
    onRetry: () => void;
    onConfirm: (selectedIds: Set<string>) => void;
    onCancel: () => void;
}

export function BrowseItemsModal({ state, browse, includesChildren, executorId, onRetry, onConfirm, onCancel }: Props) {
    const { t } = useTranslation('ingestion.sourceBuilder');
    const [selectedIds, setSelectedIds] = useState<Set<string>>(new Set());
    const [expandedIds, setExpandedIds] = useState<Set<string>>(new Set());
    const [search, setSearch] = useState('');

    const report = state.status === 'done' ? state.report : undefined;
    const items = report?.result ?? NO_ITEMS;
    const tree = useMemo(() => buildTree(items), [items]);
    const executor = executorId?.trim() || DEFAULT_EXECUTOR_ID;

    useEffect(() => {
        setSelectedIds(new Set(items.filter((item) => item.configured).map((item) => item.id)));
        setExpandedIds(getInitiallyExpandedIds(tree));
    }, [items, tree]);

    const isSearching = !!search.trim();
    const isExpanded = (id: string) => isSearching || expandedIds.has(id);
    const rows = getRows(filterTree(tree, search), isExpanded);
    const tickStates = useMemo(
        () => getTickStates(tree, selectedIds, includesChildren),
        [tree, selectedIds, includesChildren],
    );
    const selectedCount = [...tickStates.values()].filter((tickState) => tickState === 'ticked').length;

    const toggleExpanded = (id: string) =>
        setExpandedIds((previous) => {
            const next = new Set(previous);
            if (!next.delete(id)) next.add(id);
            return next;
        });

    const buttons: ModalButton[] = [{ text: t('multiStep.browse.cancel'), variant: 'text', onClick: onCancel }];
    if (state.status === 'error' || (report && items.length === 0)) {
        buttons.push({ text: t('multiStep.browse.retry'), variant: 'filled', onClick: onRetry });
    } else {
        buttons.push({
            text: t('multiStep.browse.confirm'),
            variant: 'filled',
            onClick: () => onConfirm(selectedIds),
            disabled: !report,
        });
    }

    const partialReasons = [...(report?.failures ?? []), ...(report?.warnings ?? [])];

    return (
        <Modal title={browse.buttonLabel} onCancel={onCancel} buttons={buttons} dataTestId="browse-items-modal">
            <Content>
                {state.status === 'loading' && (
                    <>
                        <Loader />
                        <div role="status">
                            <Text>{t('multiStep.browse.loading')}</Text>
                            {executor !== DEFAULT_EXECUTOR_ID && (
                                <Text color="textSecondary">{t('multiStep.browse.executor', { executor })}</Text>
                            )}
                        </div>
                    </>
                )}
                {state.status === 'error' && (
                    <Alert
                        variant="error"
                        title={t('multiStep.browse.error.title')}
                        description={t(`multiStep.browse.error.${state.code}`, { executor })}
                        errorMessage={state.detail}
                    />
                )}
                {partialReasons.length > 0 && (
                    <Alert
                        variant="warning"
                        title={t('multiStep.browse.partial.title')}
                        description={partialReasons.join(' ')}
                    />
                )}
                {report && items.length === 0 && <Text>{browse.emptyMessage}</Text>}
                {items.length > MIN_ITEMS_FOR_SEARCH && (
                    <SearchBar
                        value={search}
                        onChange={(value) => setSearch(value)}
                        placeholder={t('multiStep.browse.searchPlaceholder')}
                        width="100%"
                    />
                )}
                {rows.length > 0 && (
                    <BrowseTree
                        label={browse.buttonLabel}
                        rows={rows}
                        types={browse.types}
                        tickStates={tickStates}
                        isExpanded={isExpanded}
                        onExpandToggle={isSearching ? undefined : toggleExpanded}
                        onTickToggle={(node) =>
                            setSelectedIds((previous) => toggleNode(previous, node, includesChildren))
                        }
                    />
                )}
                {items.length > 0 && rows.length === 0 && <Text>{t('multiStep.browse.noMatches')}</Text>}
                {items.length > 0 && (
                    <div role="status">
                        <Text size="sm" color="textSecondary">
                            {t('multiStep.browse.selected', { count: selectedCount })}
                        </Text>
                    </div>
                )}
                {report?.truncated && (
                    <Text size="sm" color="textSecondary">
                        {t('multiStep.browse.truncated', { count: items.length })}
                    </Text>
                )}
            </Content>
        </Modal>
    );
}
