import { Alert, Checkbox, Loader, Modal, SearchBar, Text, spacing } from '@components';
import React, { useEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { ModalButton } from '@components/components/Modal/Modal';

import { BrowseConfig } from '@app/ingestV2/source/builder/RecipeForm/common';
import { ProbeState } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/useProbe';
import { BrowseItem } from '@app/ingestV2/source/multiStepBuilder/steps/step2ConnectionDetails/sections/recipeSection/recipeForm/fields/BrowseItems/utils';

const DEFAULT_EXECUTOR_ID = 'default';
const MIN_ITEMS_FOR_SEARCH = 10;
const NO_ITEMS: BrowseItem[] = [];

const Content = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.sm};
`;

const Items = styled.div`
    display: flex;
    flex-direction: column;
    gap: ${spacing.xsm};
    max-height: 320px;
    overflow-y: auto;
`;

const Item = styled.label`
    display: flex;
    align-items: center;
    gap: ${spacing.xsm};
    cursor: pointer;
`;

const ItemText = styled.div`
    min-width: 0;
    overflow-wrap: anywhere;
`;

interface Props {
    state: ProbeState;
    browse: BrowseConfig;
    executorId?: string | null;
    onRetry: () => void;
    onConfirm: (selectedIds: Set<string>) => void;
    onCancel: () => void;
}

export function BrowseItemsModal({ state, browse, executorId, onRetry, onConfirm, onCancel }: Props) {
    const { t } = useTranslation('ingestion.sourceBuilder');
    const [selectedIds, setSelectedIds] = useState<Set<string>>(new Set());
    const [search, setSearch] = useState('');

    const report = state.status === 'done' ? state.report : undefined;
    const items = report?.result ?? NO_ITEMS;
    const executor = executorId?.trim() || DEFAULT_EXECUTOR_ID;

    useEffect(() => {
        setSelectedIds(new Set(items.filter((item) => item.configured).map((item) => item.id)));
    }, [items]);

    const shownItems = useMemo(() => {
        const text = search.trim().toLowerCase();
        return text ? items.filter((item) => item.name.toLowerCase().includes(text)) : items;
    }, [items, search]);

    const toggle = (id: string) =>
        setSelectedIds((previous) => {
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
                {shownItems.length > 0 && (
                    <Items>
                        {shownItems.map((item) => (
                            <Item key={item.id}>
                                <Checkbox
                                    isChecked={selectedIds.has(item.id)}
                                    onCheckboxChange={() => toggle(item.id)}
                                    size="sm"
                                    justifyContent="flex-start"
                                    aria-label={item.name}
                                    dataTestId={`browse-item-${item.id}`}
                                />
                                <ItemText>
                                    <Text>{item.name}</Text>
                                    <Text size="sm" color="textSecondary">
                                        {browse.typeLabels?.[item.type] ?? item.type}
                                    </Text>
                                </ItemText>
                            </Item>
                        ))}
                    </Items>
                )}
                {items.length > 0 && shownItems.length === 0 && <Text>{t('multiStep.browse.noMatches')}</Text>}
                {report?.truncated && (
                    <Text size="sm" color="textSecondary">
                        {t('multiStep.browse.truncated', { count: items.length })}
                    </Text>
                )}
            </Content>
        </Modal>
    );
}
