import { createGlobalStyle } from 'styled-components';

export const NotificationGlobalStyle = createGlobalStyle`
    .ant-notification {
        z-index: 1013; // one above antd modal (which is 1012)
    }

    // antd 6 styles the notice as .ant-notification .ant-notification-notice; one more class keeps these ahead
    .ant-notification .datahub-notification.ant-notification-notice {
        padding: 8px;
        border-radius: 8px;
    }

    // antd 6 puts the icon and text in a flex wrapper inside the notice
    .ant-notification .datahub-notification .ant-notification-notice-wrapper {
        align-items: center;
    }

    .ant-notification .datahub-notification .ant-notification-notice-close {
        top: 8px;
        height: calc(100% - 16px); // to vertically center the close icon. 16px - sum of top and bottom padding (8px)
    }

    // Error styles
    .datahub-notification.ant-notification-notice-error {
        background-color: ${(props) => props.theme.colors.bgSurfaceError};
    }
`;
