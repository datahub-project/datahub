import { Button, Icon, SearchBar } from '@components';
import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { CaretUp } from '@phosphor-icons/react/dist/csr/CaretUp';
import { X } from '@phosphor-icons/react/dist/csr/X';
import React, { useCallback, useContext, useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useDebounce } from 'react-use';

import LineageVisualizationContext from '@app/lineageV3/LineageVisualizationContext';
import { LineageDisplayContext, LineageNodesContext } from '@app/lineageV3/common';

type SearchBarRef = React.ElementRef<typeof SearchBar>;

const SEARCH_WIDTH_PX = 240;

export default function LineageToolbarSearch() {
    const { t } = useTranslation('lineage');
    const { searchQuery, setSearchQuery, setSearchedEntity } = useContext(LineageVisualizationContext);
    const [isFocused, setIsFocused] = useState(false);

    const inputRef = useRef<SearchBarRef>(null);
    useCaptureKeyboardSearch(inputRef, setIsFocused);

    const matchedNodes = useComputeMatchedNodes();
    const searchIndex = useAssignSearchedEntity(matchedNodes);

    const prev = useCallback(
        () => setSearchedEntity(matchedNodes[(searchIndex - 1 + matchedNodes.length) % matchedNodes.length]),
        [matchedNodes, searchIndex, setSearchedEntity],
    );
    const next = useCallback(
        () => setSearchedEntity(matchedNodes[(searchIndex + 1) % matchedNodes.length]),
        [matchedNodes, searchIndex, setSearchedEntity],
    );

    const isOpen = isFocused || !!searchQuery;
    const close = useCallback(() => {
        setSearchQuery('');
        setIsFocused(false);
        setTimeout(() => inputRef.current?.blur(), 0);
    }, [setSearchQuery]);
    useCaptureEscape(isOpen, close);

    return (
        <SearchBar
            ref={inputRef}
            value={searchQuery}
            onChange={(value) => setSearchQuery(value)}
            onPressEnter={(e) => {
                if (e.shiftKey) prev();
                else next();
            }}
            placeholder={t('controls.search.placeholder')}
            width={`${SEARCH_WIDTH_PX}px`}
            // Same X as the selects' clear button, instead of the input's default filled circle
            clearIcon={<Icon icon={X} size="md" />}
            suffix={
                isOpen &&
                searchQuery && (
                    <>
                        {/* eslint-disable i18next/no-literal-string -- (untranslated-text) numeric match-position separator (e.g. "3 / 10"), not translatable */}
                        <span>
                            {matchedNodes.length ? searchIndex + 1 : 0} / {matchedNodes.length}
                        </span>
                        {/* eslint-enable i18next/no-literal-string */}
                        <Button icon={{ icon: CaretUp }} variant="text" size="sm" onClick={prev} />
                        <Button icon={{ icon: CaretDown }} variant="text" size="sm" onClick={next} />
                    </>
                )
            }
            onBlur={() => setIsFocused(false)}
            onFocus={() => setIsFocused(true)}
            data-testid="lineage-search"
        />
    );
}

function useComputeMatchedNodes() {
    const { nodes } = useContext(LineageNodesContext);
    const { shownUrns } = useContext(LineageDisplayContext);
    const { searchQuery } = useContext(LineageVisualizationContext);

    return useMemo(() => {
        if (!searchQuery) return [];
        const matches = (name: string | null | undefined) => !!name?.toLowerCase().includes(searchQuery.toLowerCase());

        return shownUrns.filter((urn) => {
            const entity = nodes.get(urn)?.entity;
            return matches(entity?.name) || matches(entity?.parent?.name);
        });
    }, [searchQuery, shownUrns, nodes]);
}

function useAssignSearchedEntity(matchedNodes: string[]) {
    const { searchQuery, searchedEntity, setSearchedEntity } = useContext(LineageVisualizationContext);

    const [searchIndex, newSearchedEntity] = useMemo(() => {
        if (!searchedEntity) {
            // No previously selected entity, default to first matched node
            return [0, matchedNodes.length ? matchedNodes[0] : null];
        }
        const index = matchedNodes.indexOf(searchedEntity);
        if (index === -1) {
            // Previously selected entity no longer in search list, default to first matched node
            return [0, matchedNodes[0]];
        }
        // Previously selected entity still in search list, keep it selected and recalculate index
        return [index, searchedEntity];
    }, [searchedEntity, matchedNodes]);

    // Add debounce so graph doesn't jump around while user is typing
    useDebounce(() => setSearchedEntity(newSearchedEntity), 300, [searchQuery]);

    return searchIndex;
}

function useCaptureKeyboardSearch(
    inputRef: React.RefObject<SearchBarRef | null>,
    setIsFocused: (value: boolean) => void,
) {
    const { isFocused } = useContext(LineageVisualizationContext);

    const handleKeyPress = useCallback(
        (e: KeyboardEvent) => {
            // Capture ctrl-f or cmd-f
            if ((e.ctrlKey || e.metaKey) && e.key === 'f') {
                e.preventDefault();
                inputRef.current?.focus();
                setIsFocused(true);
            }
        },
        [inputRef, setIsFocused],
    );

    useEffect(() => {
        if (isFocused) {
            document.addEventListener('keydown', handleKeyPress);
            return () => {
                document.removeEventListener('keydown', handleKeyPress);
            };
        }
        return () => {};
    }, [handleKeyPress, isFocused]);
}

function useCaptureEscape(isOpen: boolean, close: () => void) {
    const { isFocused } = useContext(LineageVisualizationContext);

    const handleKeyPress = useCallback(
        (e: KeyboardEvent) => {
            if (e.key === 'Escape') {
                close();
            }
        },
        [close],
    );

    useEffect(() => {
        if (isFocused && isOpen) {
            document.addEventListener('keydown', handleKeyPress);
            return () => {
                document.removeEventListener('keydown', handleKeyPress);
            };
        }
        return () => {};
    }, [isOpen, handleKeyPress, isFocused]);
}
