import federation from '@originjs/vite-plugin-federation';
import { execFileSync } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { build } from 'vite';

const fixture = path.dirname(fileURLToPath(import.meta.url));
const name = process.argv[2];
if (!name) {
    // The federation plugin keeps its Rollup file references in module-level state.
    for (const target of ['host', 'remote']) {
        execFileSync(process.execPath, [fileURLToPath(import.meta.url), target], { stdio: 'inherit' });
    }
} else {
    const root = path.join(fixture, name);
    const remote = name === 'remote';
    await build({
        configFile: false,
        root,
        resolve: { alias: { '@app': path.resolve(fixture, '../../src/app') } },
        base: name === 'host' ? '/' : `/${name}/`,
        build: {
            target: 'esnext',
            outDir: path.join(fixture, 'build', name === 'host' ? '.' : name),
            emptyOutDir: true,
            rollupOptions: { input: path.join(root, 'index.html') },
        },
        plugins: [
            federation({
                name,
                ...(remote ? { exposes: { './mount': path.join(root, 'mount.jsx') } } : { remotes: { fixture: '' } }),
            }),
        ],
    });
}
