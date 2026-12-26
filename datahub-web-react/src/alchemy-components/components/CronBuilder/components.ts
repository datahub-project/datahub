import styled, { createGlobalStyle } from 'styled-components';

/**
 * Repaints the backgrounds that `react-js-cron`'s shipped `dist/styles.css`
 * hardcodes as light-mode colors: the disabled (`#f5f5f5`) and error
 * (`#fff6f6`) selects. Its error rule outranks our global antd theming, so it
 * is overridden here.
 *
 * `display: contents` keeps the wrapper out of layout, so callers lay out the
 * cron fields exactly as if `<Cron />` were rendered directly.
 */
export const CronBuilderContainer = styled.div`
    display: contents;

    .react-js-cron-custom-select {
        background: ${(props) => props.theme.colors.bgInput};
    }

    .react-js-cron-disabled .react-js-cron-select.ant-select-disabled,
    .react-js-cron-disabled .react-js-cron-custom-select {
        background: ${(props) => props.theme.colors.bgInputDisabled};
    }

    .react-js-cron-error .react-js-cron-custom-select,
    .react-js-cron-error .react-js-cron-select {
        background: ${(props) => props.theme.colors.bgSurfaceError};
        border-color: ${(props) => props.theme.colors.borderError};
    }
`;

/**
 * The cron dropdowns render in a portal outside the component tree, so they can
 * only be styled globally. `react-js-cron` puts this class on every dropdown.
 */
export const CronDropdownGlobalStyles = createGlobalStyle`
    .react-js-cron-select-dropdown.ant-select-dropdown {
        .ant-select-item {
            color: ${(props) => props.theme.colors.textSecondary};
            font-size: 14px;
            font-weight: 400;
        }
    }
`;
