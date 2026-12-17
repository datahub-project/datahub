# Vendored ODCS JSON Schemas

This directory contains JSON Schema files copied unmodified from
[bitol-io/open-data-contract-standard](https://github.com/bitol-io/open-data-contract-standard)
and used to validate ODCS YAML input. Apache 2.0 — see the upstream
[LICENSE](https://github.com/bitol-io/open-data-contract-standard/blob/main/LICENSE).
The Bitol Project is part of the Linux Foundation AI & Data Foundation.

## Pinned versions

Bitol fixes a released schema in place: the "rolling" `odcs-json-schema-vX.Y.Z.json`
file changes after the release tag. For v3.1.0 and later it also keeps frozen, dated
snapshots (`odcs-json-schema-vX.Y.Z-YYYYMMDD.json`). The v3.1.0 and v3.2.0 copies here
are the newest snapshots, read at a pinned commit. They carry two fixes the files at the
release tags lack: quality rules may combine operators (`mustBeGreaterThan` with
`mustBeLessThan`), and v3.1.0 ids may contain `:`, as RFC-0026a allows. v3.0.2 has no
snapshots, so it comes from its tag.

| File               | Upstream file and ref                                                                                                                                                                                      | SHA-256                                                            |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| `odcs-v3.0.2.json` | [`odcs-json-schema-v3.0.2.json` at tag `v3.0.2`](https://github.com/bitol-io/open-data-contract-standard/blob/v3.0.2/schema/odcs-json-schema-v3.0.2.json)                                                  | `fc9d774ea73d13b473a52868eb8e66784f3a031794d1d22dd94d76f8c9c07c79` |
| `odcs-v3.1.0.json` | [`odcs-json-schema-v3.1.0-20261029.json` at `c1708cd`](https://github.com/bitol-io/open-data-contract-standard/blob/c1708cd791e339e882675e427332998f1d67860f/schema/odcs-json-schema-v3.1.0-20261029.json) | `a08dc32c00a6cc8ae871aa7dbd0324c7b430d6876e04af820193a1fe5ac10061` |
| `odcs-v3.2.0.json` | [`odcs-json-schema-v3.2.0-20261029.json` at `c1708cd`](https://github.com/bitol-io/open-data-contract-standard/blob/c1708cd791e339e882675e427332998f1d67860f/schema/odcs-json-schema-v3.2.0-20261029.json) | `015669375144f70d5b961dcfa0fdaad4a7f6c07e4cead34bd57402e5d466762d` |

The authoritative checksums are tracked in `CHECKSUMS.sha256` next to
the schemas. Any change to a schema file must be accompanied by a
deliberate update to that checksum file in the same commit.

## Refreshing

Run `metadata-ingestion/scripts/refresh_odcs_schemas.sh` to update one
or more vendored copies from upstream:

```bash
# Refresh all pinned versions
metadata-ingestion/scripts/refresh_odcs_schemas.sh

# Refresh only v3.1.0
metadata-ingestion/scripts/refresh_odcs_schemas.sh v3.1.0
```

The script downloads each file at the ref pinned in the script (a release tag,
or the commit holding the dated snapshot),
recomputes the SHA-256, and verifies it against `CHECKSUMS.sha256`
**before** overwriting the vendored copy. A hash mismatch aborts with a
non-zero exit and instructs the operator to either (a) update
`CHECKSUMS.sha256` deliberately as part of the same commit, or
(b) investigate possible upstream tampering or unintended modification.

## License attribution

```
Copyright Bitol authors.
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```
