## Overview

GitHub hosts source files, documentation, and knowledge bases in git repositories. Learn more in the [official GitHub documentation](https://docs.github.com/).

The DataHub `github-documents` integration ingests markdown and text files from a GitHub repository as Document entities. Folder structure in the repository is preserved as parent-child document relationships in DataHub.

## Concept Mapping

| Source Concept                                                           | DataHub Concept                                                                             | Notes                                                                                                                               |
| ------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------- |
| Repository (root)                                                        | [Document](../../metamodel/entities/document.md) (subtype: —)                               | Folder document named after the repository. Requires `create_repo_root_document` (default `true`) and no `parent_document_urn` set. |
| Repository folder                                                        | [Document](../../metamodel/entities/document.md) (subtype: —)                               | Metadata-only folder document for each directory containing imported files; files nest beneath it.                                  |
| Markdown / text file                                                     | [Document](../../metamodel/entities/document.md) (subtype: —)                               | Native (editable) or external (read-only) per `document_import_mode` (default `NATIVE`).                                            |
| OKF concept file (markdown with `type` frontmatter inside an OKF bundle) | [Document](../../metamodel/entities/document.md) (subtype: value of the frontmatter `type`) | Also emits `okfProperties`. Opt-in via `enable_okf` (default `false`).                                                              |
| OKF frontmatter `owners`, `tags`, `glossary_terms`                       | `ownership`, `globalTags`, `glossaryTerms` on the document                                  | Opt-in via `enable_okf` (default `false`). Owners must be emails or existing users; glossary terms must already exist.              |
| Repository, branch, file path, commit SHA                                | `customProperties` on `documentInfo`                                                        | Stored on every document for traceability.                                                                                          |
| Platform instance                                                        | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —)     | Set on every document from `platform_instance`, or the `owner/repo` name when unset.                                                |
