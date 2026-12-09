import { render } from '@testing-library/react';
import React from 'react';
import { ThemeProvider } from 'styled-components';
import { describe, expect, it, vi } from 'vitest';

import LoginForm from '@app/auth/loginV2/LoginForm';
import { LoginFormValues } from '@app/auth/shared/types';
import { AuthForm } from '@app/auth/shared/useAuthForm';
import themeV2 from '@conf/theme/themeV2';

const form: AuthForm<LoginFormValues> = {
    values: { username: '', password: '' },
    errors: {},
    isSubmitDisabled: true,
    setFieldValue: vi.fn(),
    setFieldValues: vi.fn(),
    submit: vi.fn(),
};

describe('LoginForm', () => {
    it('keeps the username and password input ids the antd login form rendered', () => {
        // Recorded sessions (Meticulous, password managers, e2e scripts) target these selectors.
        // The antd Form.Item name="username" / name="password" markup set the ids before #20162.
        const { container } = render(
            <ThemeProvider theme={themeV2}>
                <LoginForm form={form} />
            </ThemeProvider>,
        );

        expect(container.querySelector('input#username')).toBeInTheDocument();
        expect(container.querySelector('input#password[type=password]')).toBeInTheDocument();
    });
});
