import React from 'react';
import {
    __federation_method_getRemote as getRemote,
    __federation_method_setRemote as setRemote,
} from 'virtual:__federation__';

// The fixture builds independently of the host's Vite aliases.
// eslint-disable-next-line import-alias/import-alias
import { parseTrustedEsmOrigins, resolveEsmRemoteEntry } from '../../../src/app/mfeframework/esmRemoteEntry';

async function verify() {
    const config = await fetch('/fixture-config.json').then((response) => response.json());
    const url = resolveEsmRemoteEntry(
        config.remoteEntry,
        new URL(window.location.origin),
        parseTrustedEsmOrigins(config.trustedEsmOrigins),
    );
    setRemote('fixture', { format: 'esm', from: 'vite', url });
    const remote = await getRemote('fixture', './mount');
    // The remote pins a React version the host does not use, so a match means it shared the host's copy.
    if (remote.reactVersion === React.version) {
        throw Error('Expected the remote to bundle its own React');
    }
    let listener;
    const element = document.getElementById('root');
    const cleanup = remote.mount(element, {
        contractVersion: 1,
        slot: 'nav.page',
        area: 'app',
        basePath: '/fixture',
        theme: { id: 'light', colors: { textBrand: '#123456' }, styles: {} },
        subscribeTheme(cb) {
            listener = cb;
            return () => {
                listener = undefined;
            };
        },
        navigate() {},
    });
    const label = element.firstElementChild;
    if (label.textContent !== 'light' || getComputedStyle(label).color !== 'rgb(18, 52, 86)')
        throw Error('Initial theme mismatch');
    listener({ id: 'themeV2Dark', colors: { textBrand: '#abcdef' }, styles: {} });
    if (
        label !== element.firstElementChild ||
        label.textContent !== 'themeV2Dark' ||
        getComputedStyle(label).color !== 'rgb(171, 205, 239)'
    )
        throw Error('Live switch failed');
    cleanup();
    if (listener || element.childElementCount) throw Error('Cleanup failed');
    document.body.dataset.fixture = 'passed';
}
verify().catch((error) => {
    document.body.textContent = String(error);
});
