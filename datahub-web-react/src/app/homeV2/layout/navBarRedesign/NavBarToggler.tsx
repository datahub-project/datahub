import { Button } from '@components';
import { Sidebar } from '@phosphor-icons/react/dist/csr/Sidebar';
import React from 'react';
import { useTranslation } from 'react-i18next';
import styled from 'styled-components';

import { useNavBarContext } from '@app/homeV2/layout/navBarRedesign/NavBarContext';
import analytics, { EventType } from '@src/app/analytics';

const Toggler = styled(Button)`
    margin: 0 0 0 auto;
`;

export default function NavBarToggler() {
    const { toggle, isCollapsed } = useNavBarContext();
    const { t } = useTranslation('home.v2');

    function handleToggle() {
        analytics.event({ type: EventType.NavBarExpandCollapse, isExpanding: isCollapsed });
        toggle();
    }

    return (
        <Toggler
            variant="text"
            color="gray"
            icon={{ icon: Sidebar, size: 'xl' }}
            onClick={handleToggle}
            aria-label={t('navBar.togglerAriaLabel')}
            data-testid="nav-bar-toggler"
        />
    );
}
