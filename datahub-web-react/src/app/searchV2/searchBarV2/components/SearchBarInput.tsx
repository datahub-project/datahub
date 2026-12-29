import { XCircle } from '@phosphor-icons/react/dist/csr/XCircle';
import { InputRef } from 'antd';
import React, { forwardRef, useCallback, useEffect, useState } from 'react';
import styled from 'styled-components';

import ViewSelectButton from '@app/entityV2/view/select/ViewSelectButton';
import ViewSelectButtonWithPopover from '@app/entityV2/view/select/ViewSelectButtonWithPopover';
import { V2_SEARCH_BAR_VIEWS } from '@app/onboarding/configV2/HomePageOnboardingConfig';
import { Icon, SearchBar, radius, transition } from '@src/alchemy-components';
import { useShowNavBarRedesign } from '@src/app/useShowNavBarRedesign';

const StyledSearchBar = styled(SearchBar)<{ $isShowNavBarRedesign?: boolean }>`
    border-width: 2px !important;
    border-color: ${(props) => props.theme.colors.border};
    padding-right: 4px !important;

    &.ant-input-affix-wrapper {
        padding-right: 4px !important;
    }

    ${(props) =>
        !props.$isShowNavBarRedesign &&
        `
        background: ${props.theme.colors.bgSurfaceDarker};
        border-color: transparent;

        &:hover,
        &:focus,
        &:focus-within {
            border-color: ${props.theme.colors.borderBrand} !important;
        }

        .ant-input, .ant-input-clear-icon {
            color: ${props.theme.colors.textBrandOnBgFill};
            background: ${props.theme.colors.bgSurfaceDarker};
        }
 `}
`;

const ViewSelectContainer = styled.div`
    display: flex;
    align-items: center;
    align-self: center;
`;

const Wrapper = styled.div<{ $open?: boolean; $isShowNavBarRedesign?: boolean }>`
    background: transparent;
    width: 100%;
    min-width: 500px;

    ${(props) =>
        props.$isShowNavBarRedesign &&
        `
 padding: ${radius.md};
 transition: all ${transition.easing['ease-in']} ${transition.duration.slow};
 border-radius: ${radius.lg} ${radius.lg} ${radius.none} ${radius.none};
 `}

    ${(props) =>
        props.$open &&
        props.$isShowNavBarRedesign &&
        `
background: ${props.theme.colors.bgSurface};
        box-shadow: ${props.theme.colors.shadowXl};
 `}
`;

const SuffixWrapper = styled.div`
    display: inline-flex;
    flex-direction: row;
    align-items: center;
    align-self: center;
`;

interface Props {
    defaultValue?: string;
    onChange?: (event: React.ChangeEvent<HTMLInputElement>) => void;
    onSearch?: () => void;
    onFocus?: () => void;
    onBlur?: () => void;
    onViewsClick?: () => void;
    onClear?: () => void;
    isDropdownOpened?: boolean;
    placeholder?: string;
    viewsEnabled?: boolean;
    viewsWithPopover?: boolean;
    isViewsSelectOpened?: boolean;
    setIsViewsSelectOpened?: (value: boolean) => void;
    width?: string;
    onCompositionStart?: React.CompositionEventHandler<HTMLInputElement>;
    onCompositionEnd?: React.CompositionEventHandler<HTMLInputElement>;
}

const SearchBarInput = forwardRef<InputRef, Props>(
    (
        {
            defaultValue,
            onChange,
            onSearch,
            onFocus,
            onBlur,
            onViewsClick,
            onClear,
            isDropdownOpened,
            placeholder,
            viewsEnabled,
            viewsWithPopover,
            width,
            isViewsSelectOpened,
            setIsViewsSelectOpened,
            onCompositionStart,
            onCompositionEnd,
        },
        ref,
    ) => {
        const [isFocused, setIsFocused] = useState<boolean>(false);
        const isShowNavBarRedesign = useShowNavBarRedesign();

        const onFocusHandler = useCallback(() => {
            setIsFocused(true);
            onFocus?.();
        }, [onFocus]);

        const onBlurHandler = useCallback(() => {
            setIsFocused(false);
            onBlur?.();
        }, [onBlur]);

        const onKeyDown = useCallback((e: React.KeyboardEvent<HTMLInputElement>) => {
            // disable changing position of cursor by keys used to change selected item in the search bar's response
            if (['ArrowUp', 'ArrowDown'].includes(e.key)) {
                e.preventDefault();
            }
        }, []);

        const onViewSelectContainerClickHandler = (event: React.MouseEvent) => {
            event.stopPropagation(); // do not open the autocomplete's dropdown by clicking on the views button
        };

        // antd 6's select focuses its input and opens on mousedown. Stop that, and keep focus off the
        // views button as antd 5's mousedown handler did, or the search bar shows as focused.
        // React bubbles events from the portalled views popover too; leave those alone so its
        // inputs can still take focus.
        const onViewSelectContainerMouseDownHandler = (event: React.MouseEvent) => {
            event.stopPropagation();
            if (event.currentTarget.contains(event.target as Node)) event.preventDefault();
        };

        const onViewsClickHandler = (isOpen: boolean) => {
            setIsViewsSelectOpened?.(isOpen);
            onViewsClick?.();
        };

        useEffect(() => {
            // Automatically close the views select when the autocomplete's dropdown is opened event by keyboard shortcut
            if (isDropdownOpened) setIsViewsSelectOpened?.(false);
        }, [isDropdownOpened, setIsViewsSelectOpened]);

        return (
            <Wrapper $open={isDropdownOpened} $isShowNavBarRedesign={isShowNavBarRedesign}>
                <StyledSearchBar
                    defaultValue={defaultValue}
                    placeholder={placeholder}
                    onPressEnter={onSearch}
                    onKeyDown={onKeyDown}
                    onChange={(_, event) => onChange?.(event)}
                    data-testid="search-input"
                    onFocus={onFocusHandler}
                    onBlur={onBlurHandler}
                    allowClear={isDropdownOpened || isFocused}
                    clearIcon={<Icon onClick={onClear} icon={XCircle} size="2xl" data-testid="button-clear" />}
                    ref={ref}
                    onCompositionStart={onCompositionStart}
                    onCompositionEnd={onCompositionEnd}
                    forceUncontrolled
                    suffix={
                        <SuffixWrapper>
                            {viewsEnabled && (
                                <ViewSelectContainer
                                    onClick={onViewSelectContainerClickHandler}
                                    onMouseDown={onViewSelectContainerMouseDownHandler}
                                    id={V2_SEARCH_BAR_VIEWS}
                                >
                                    {viewsWithPopover ? (
                                        <ViewSelectButtonWithPopover
                                            isOpen={isViewsSelectOpened}
                                            onOpenChange={onViewsClickHandler}
                                        />
                                    ) : (
                                        <ViewSelectButton />
                                    )}
                                </ViewSelectContainer>
                            )}
                        </SuffixWrapper>
                    }
                    width={width ?? (isShowNavBarRedesign ? '664px' : '620px')}
                    height="44px"
                    $isShowNavBarRedesign={isShowNavBarRedesign}
                />
            </Wrapper>
        );
    },
);

export default SearchBarInput;
