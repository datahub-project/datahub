## Overview

GitHub hosts source files, documentation, and knowledge bases in git repositories. Learn more in the [official GitHub documentation](https://docs.github.com/).

The DataHub `github-documents` integration ingests markdown and text files from a GitHub repository as Document entities. Folder structure in the repository is preserved as parent-child document relationships in DataHub.

## Concept Mapping

| Source Concept                                                       | DataHub Concept                                   | Notes                                                                                                                                     |
| -------------------------------------------------------------------- | ------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| Repository (root)                                                    | Document                                          | Folder document named after the repository; created when `create_repo_root_document: true` (default) and no `parent_document_urn` is set. |
| Repository folder                                                    | Document                                          | Metadata-only folder document for each directory containing imported files; files nest beneath it.                                        |
| Markdown / text file                                                 | Document                                          | Native (editable) or external (read-only) depending on config.                                                                            |
| Repository + branch                                                  | Custom metadata                                   | Stored on documents for traceability.                                                                                                     |
| OKF concept frontmatter (`type`, `owners`, `tags`, `glossary_terms`) | Document subtype, ownership, tags, glossary terms | Only when `enable_okf: true`. Owners must be emails or existing users; glossary terms must already exist.                                 |
