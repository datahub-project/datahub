# Micro-Frontends in DataHub

DataHub loads micro-frontends from a YAML registry. Remotes can use [webpack Module Federation](https://webpack.js.org/concepts/module-federation/) or [Vite ESM federation](#vite-remotes-and-mount-contract-v1).

> **Note:** Exporting your `<App/>` component is not sufficient.  
> You must export a `mount` function that accepts a DOM element and renders your app inside it.  
> This approach allows DataHub to support MFEs built with any framework (React, Angular, Vue, Svelte, etc.).

## Getting Started Locally

To get started, refer to the [Module Federation documentation](https://webpack.js.org/concepts/module-federation/), online tutorials (such as [this example](https://medium.com/paloit/a-beginners-guide-to-micro-frontends-with-webpack-module-federation-712f3855f813)), or use your preferred AI tool to write and expose your app's `mount()` function via a remote entry.

A variety of Module Federation examples are available [here](https://github.com/module-federation/module-federation-examples/).  
Most examples include both a "host app" and a "remote app." For DataHub, you only need to implement the "remote app," as DataHub acts as the host.

### Edit the Configuration File

Edit [`mfe.config.local.yaml`](https://github.com/datahub-project/datahub/blob/master/datahub-web-react/src/app/mfeframework/datahub-frontend/conf/mfe.config.local.yaml) to resemble the following:

```yaml
topLevelMenuTitle: My Apps
subNavigationMode: false
microFrontends:
    - id: HelloWorld
      label: HelloWorld DEV
      path: /helloworld-mfe
      remoteEntry: http://localhost:3002/remoteEntry.js
      module: helloWorldMFE/mount
      flags:
          enabled: true
          showInNav: true
      navIcon: HandWaving
```

To ensure compatibility between the DataHub MFE configuration above and your actual MFE, verify the following:

- The HelloWorld app is running on `localhost:3002`.
- The HelloWorld Webpack configuration includes:

```
  plugins: [
    // ...other plugins...
    new ModuleFederationPlugin({
      name: 'helloWorldMFE',
      filename: 'remoteEntry.js',
      exposes: {
        './mount': './src/whatever/sub/path/mount.tsx',
      },
      // ...other options...
    }),
    // ...other plugins...
  ]
```

### Tuning the Remote Load Timeout

DataHub waits a fixed amount of time for an MFE's remote module to load before giving up and
rendering the "not available at this time" error state. The default is **10000 ms**, which can be
too short for a large bundle or a slow network.

Set `loadTimeoutMs` (in milliseconds) at the top level to change it for every MFE:

```yaml
topLevelMenuTitle: My Apps
subNavigationMode: false
loadTimeoutMs: 30000 # applies to every MFE below
microFrontends:
    - id: HelloWorld
      label: HelloWorld DEV
      path: /helloworld-mfe
      remoteEntry: http://localhost:3002/remoteEntry.js
      module: helloWorldMFE/mount
      flags:
          enabled: true
          showInNav: true
      navIcon: HandWaving
```

When `loadTimeoutMs` is not set, 10000 ms is used, so existing configs keep working unchanged. A
value that is not a positive number, or is above 2147483647 (the browser timer limit), is logged and
ignored — it falls back to 10000 ms rather than taking the MFE offline.

Note that `datahub-frontend` reads the config file once at startup and serves it with a 5-minute
browser cache. The UI reuses a successful registry response for the lifetime of the loaded page.
After restarting `datahub-frontend` with a changed registry, reload the page once its HTTP cache expires.

### Build the `datahub-frontend` Binary

```shell
cd datahub-frontend
../gradlew build
```

### Run the Binary

```shell
cd run
./run-local-frontend
```

By default, the above script ([run-local-frontend](https://github.com/datahub-project/datahub/blob/master/datahub-web-react/src/app/mfeframework/datahub-frontend/run/run-local-frontend)) uses the [`frontend.env`](https://github.com/datahub-project/datahub/blob/master/datahub-web-react/src/app/mfeframework/datahub-frontend/run/frontend.env) file, which sets the `MFE_CONFIG_FILE_PATH` environment variable to point to your edited [`mfe.config.local.yaml`](https://github.com/datahub-project/datahub/blob/master/datahub-web-react/src/app/mfeframework/datahub-frontend/conf/mfe.config.local.yaml).

Additionally, this section in [`frontend.env`](https://github.com/datahub-project/datahub/blob/master/datahub-web-react/src/app/mfeframework/datahub-frontend/run/frontend.env):

```
PORT=9002
```

ensures the app is available at [http://localhost:9002](http://localhost:9002).

### Start Supporting Services

As described in the [DataHub Quickstart Guide](/docs/quickstart), you will need to start several supporting services to use the DataHub GUI.

### Test Your MFE

Navigate to [http://localhost:9002](http://localhost:9002).  
You should see a waving hand menu item in the left navigation bar.

## Telemetry

DataHub records product analytics events for MFEs through the same pipeline as every other UI
event (see [`src/app/analytics/README.md`](../analytics/README.md)). Events are sent to GMS and
indexed in the `datahub_usage_event` index, and to any configured third-party provider (Mixpanel,
Amplitude, Google Analytics). Every event carries the standard base fields, including `actorUrn`,
`timestamp`, and `browserId`, so you can answer "who uses this MFE" and "how often" by filtering on
the fields below.

| Event              | When it fires                                                                    | MFE-specific fields                                                         |
| ------------------ | -------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| `MfePageViewEvent` | An `/mfe/<path>` route renders, whether reached from the nav bar or a direct URL | `mfeId`, `mfeLabel`, `mfePath`                                              |
| `MfeLoadEvent`     | The remote module load settles, successfully or not                              | `mfeId`, `mfeLabel`, `outcome`, `durationMs`, `loadTimeoutMs`               |
| `NavBarItemClick`  | The MFE's nav bar entry is clicked                                               | `label` (the MFE label, or the menu title with `subLabel` in dropdown mode) |
| `PageViewEvent`    | Any route change, including `/mfe/<path>`                                        | none (filter on the page path)                                              |

`outcome` on `MfeLoadEvent` is one of:

- `success`: the remote's `mount` function was called.
- `timeout`: the remote did not load within `loadTimeoutMs`.
- `load_error`: fetching or unwrapping the remote module failed (for example, `remoteEntry.js` returned an error).
- `invalid_mount`: the remote loaded but exposed no `mount` function.
- `container_missing`: the host container element was not in the DOM.
- `disabled`: the MFE has `flags.enabled: false`, so it was not mounted.
- `abandoned`: the user left the page before the remote finished loading.

A visit that produces an `MfePageViewEvent` with no matching `MfeLoadEvent` means the user navigated
away before the load settled and the page unmounted before the remote responded.

## Deploying to Kubernetes

Suppose HelloWorld is deployed at `https://mydomain-dev.com/helloworld/remoteEntry.js`.

Edit [`mfe.config.dev.yaml`](https://github.com/datahub-project/datahub/blob/master/datahub-web-react/src/app/mfeframework/datahub-frontend/conf/mfe.config.dev.yaml). This file will be similar to your local configuration, but update the `remoteEntry` field:

```
remoteEntry: https://mydomain-dev.com/helloworld/remoteEntry.js
```

**Note:** The above file name and location is just an example. You may create any file and place it in a separate configuration repository, depending on your organization's practices.

In your Kubernetes YAML, ensure the environment variable `MFE_CONFIG_FILE_PATH` points to your configuration via volumes and volume mounts:

```yaml
  env:
    - name: MFE_CONFIG_FILE_PATH
      value: /mfeconfig/mfe.config.dev.yaml
  volumeMounts:
    - name: mfe-config
      mountPath: /mfeconfig
      readOnly: true

volumes:
  - name: mfe-config
    configMap:
      name: datahub-mfe-config
```

Then include the file in the ConfigMap following Kubernetes best practices.

## Vite remotes and mount contract v1

Set `format: esm` and `from: vite` on the YAML entry for a Vite remote. Its
Path-relative entries resolve from the deployment base, including on trailing-slash routes. The
remoteEntry can use a same-origin HTTP(S) URL or a path relative to the deployment base.
To load an ESM remote from another origin, the deployment operator must list its exact HTTPS origin in the
top-level server-managed MFE YAML and use an absolute HTTPS remoteEntry URL:

```yaml
trustedEsmOrigins:
    - https://ui.example.org:8443
microFrontends:
    - id: example
      label: Example
      path: /example
      navIcon: Globe
      flags: { enabled: true, showInNav: true }
      module: example/mount
      format: esm
      from: vite
      remoteEntry: https://ui.example.org:8443/assets/remoteEntry.js
```

The scheme, hostname and port must match. Wildcards, credentials, paths, queries and fragments are invalid
in the allowlist. A malformed list disables external ESM entries. An absent or empty list allows same-origin
entries only. Legacy webpack entries retain their existing behavior.

Trusting an origin lets its JavaScript run with the host page's privileges. Authorize only origins whose code,
assets, redirects and release process you control. The remote must serve its entry and imported chunks with CORS
headers permitting the host origin. Host Content Security Policy must also allow the remote assets.

The remote bundles its own UI dependencies and mounts an independent root.
Copy the [v1 mount contract](https://github.com/datahub-project/datahub/blob/master/datahub-web-react/src/app/mfeframework/contract.ts) and its theme type dependencies into
the remote, adapting the imports to your local paths. For example, a remote that
keeps its copy in `contract.ts` can expose:

```ts
import type { Mount } from './contract';

export const mount: Mount = (element, props) => {
    element.textContent = props.theme.id;
    const unsubscribe = props.subscribeTheme((theme) => {
        element.textContent = theme.id;
    });
    return () => {
        unsubscribe();
        element.textContent = '';
    };
};
```

`PresentationTheme` contains the resolved host theme’s `id`, optional
`brandSeed`, `colors` and `styles`. The field definitions are in
[Theme](https://github.com/datahub-project/datahub/blob/master/datahub-web-react/src/conf/theme/types.ts) and [ColorTheme](https://github.com/datahub-project/datahub/blob/master/datahub-web-react/src/conf/theme/colorThemes/types.ts).
Map the tokens you use onto the remote’s own styling. Render from the initial
theme, then subscribe to live updates, including tenant branding and dark mode.
Use `navigate(path)` for host links. Navigation pages use `nav.page`. Settings pages also have a route prefix and differ only in which host navigation owns them, so they use `area: settings` (default: app).

Declare placement inside the registry entry. For example, replace the legacy fields:

```yaml
slot: settings
path: /settings/example
navIcon: AppWindow
flags: { enabled: true, showInNav: true }
```

with:

```yaml
flags: { enabled: true }
placement: { slot: nav.page, area: settings, path: /settings/example, navIcon: AppWindow, showInNav: true }
```

Keep id, label, remoteEntry and module on the entry. Flat YAML remains accepted. A placement without a slot defaults to nav.page. Only page placements are supported.

During a rolling upgrade, older hosts call `mount(element, {})`. Deploy a remote that checks for `contractVersion === 1` before accessing v1 services and supplies its own defaults for older hosts. The registry’s flat YAML format is independent of the runtime props.

ESM mounts must return a synchronous cleanup function. Legacy webpack mounts may return null or undefined. During cleanup, unsubscribe from theme changes,
remove listeners and unmount the independent root.

Page remotes can read the initial window location and listen for `datahub:mfe-location` events with pathname, search and hash on host history changes. Remove listeners during cleanup. App routes retain the /mfe prefix; settings pages use a path under /settings. Enabled pages with showInNav appear in their own area.
