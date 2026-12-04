import React, { useState } from 'react';
import { flushSync } from 'react-dom';
import { createRoot } from 'react-dom/client';

export const reactVersion = React.version;

export function mount(element, props) {
    if (
        props.contractVersion !== 1 ||
        props.slot !== 'nav.page' ||
        props.area !== 'app' ||
        props.basePath !== '/fixture'
    ) {
        throw Error('Expected the app page mount context');
    }
    const root = createRoot(element);
    function Label() {
        const [theme, setTheme] = useState(props.theme);
        React.useLayoutEffect(() => props.subscribeTheme((value) => flushSync(() => setTheme(value))), []);
        return <span style={{ color: theme.colors.textBrand }}>{theme.id}</span>;
    }
    flushSync(() => root.render(<Label />));
    return () => root.unmount();
}
