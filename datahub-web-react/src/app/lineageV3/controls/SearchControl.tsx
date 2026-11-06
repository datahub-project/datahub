import { Button, SearchBar } from '@components';
import { CaretDown } from '@phosphor-icons/react/dist/csr/CaretDown';
import { CaretUp } from '@phosphor-icons/react/dist/csr/CaretUp';
import { MagnifyingGlass } from '@phosphor-icons/react/dist/csr/MagnifyingGlass';
import { X } from '@phosphor-icons/react/dist/csr/X';
import React, { useCallback, useContext, useEffect, useMemo, useRef, useState } from 'react';
import { useTranslation } from 'react-i18next';
import { useDebounce } from 'react-use';
import { Panel } from 'reactflow';
import styled from 'styled-components';

import { inputContainerStyles } from '@components/components/Input/components';

import LineageVisualizationContext from '@app/lineageV3/LineageVisualizationContext';
import { LineageDisplayContext, LineageNodesContext } from '@app/lineageV3/common';

const StyledPanel = styled(Panel)`
    margin-top: 20px;
`;

type SearchInputRef = React.ElementRef<typeof SearchBar>;

const StyledInput = styled(SearchBar)`
    ${inputContainerStyles};
    min-width: 50px;
    min-height: 50px;
    width: ${({ width }) => width};

    display: flex;
    align-items: center;
    justify-content: center;

    font-size: 14px;

    border-color: ${(props) => props.theme.colors.border} !important;
    box-shadow: none !important;
`;

const ClosedSearchIcon = styled(MagnifyingGlass)`
    margin-left: 8px;
    font-size: 16px;
`;

const OpenSearchIcon = styled(MagnifyingGlass)``;

const VerticalDivider = styled.hr<{ margin: number }>`
    align-self: stretch;
    height: auto;
    margin: 0 ${({ margin }) => margin}px;
    border: 0.5px solid ${(props) => props.theme.colors.border};
    vertical-align: text-top;
`;

export default function SearchControl() {
    const { t } = useTranslation('lineage');
    const { searchQuery, setSearchQuery, setSearchedEntity } = useContext(LineageVisualizationContext);
    const [isFocused, setIsFocused] = useState(false);

    const inputRef = useRef<SearchInputRef>(null);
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

    const [isOpenDelayed, setIsOpenDelayed] = useState(isOpen);
    useEffect(() => {
        const timeout = setTimeout(() => setIsOpenDelayed(isOpen), 200);
        return () => clearTimeout(timeout);
    }, [isOpen]);

    return (
        <StyledPanel position="top-left">
            <StyledInput
                ref={inputRef}
                value={searchQuery}
                onChange={(value) => setSearchQuery(value)}
                onPressEnter={(e) => {
                    if (e.shiftKey) prev();
                    else next();
                }}
                placeholder={isOpen ? t('controls.search.placeholder') : ''}
                width={isOpen || isOpenDelayed ? '250px' : '40px'}
                height="50px"
                allowClear={false}
                prefix={isOpen ? <OpenSearchIcon /> : <ClosedSearchIcon />}
                suffix={
                    isOpen &&
                    searchQuery && (
                        <>
                            {/* eslint-disable i18next/no-literal-string -- (untranslated-text) numeric match-position separator (e.g. "3 / 10"), not translatable */}
                            <span>
                                {matchedNodes.length ? searchIndex + 1 : 0} / {matchedNodes.length}
                            </span>
                            {/* eslint-enable i18next/no-literal-string */}
                            <VerticalDivider margin={8} />
                            <Button icon={{ icon: CaretUp }} variant="outline" size="sm" onClick={prev} />
                            <Button icon={{ icon: CaretDown }} variant="outline" size="sm" onClick={next} />
                            <Button icon={{ icon: X }} variant="outline" size="sm" onClick={close} />
                        </>
                    )
                }
                onBlur={() => setIsFocused(false)}
                onFocus={() => setIsFocused(true)}
            />
        </StyledPanel>
    );
}

function useComputeMatchedNodes() {
    const { nodes } = useContext(LineageNodesContext);
    const { shownUrns } = useContext(LineageDisplayContext);
    const { searchQuery } = useContext(LineageVisualizationContext);

    return useMemo(() => {
        if (!searchQuery) return [];

        return shownUrns.filter((urn) => {
            const entity = nodes.get(urn)?.entity;
            return (
                entity?.name.toLowerCase()?.includes(searchQuery.toLowerCase()) ||
                entity?.parent?.name?.toLowerCase().includes(searchQuery.toLowerCase())
            );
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

function useCaptureKeyboardSearch(inputRef: React.RefObject<SearchInputRef>, setIsFocused: (value: boolean) => void) {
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
