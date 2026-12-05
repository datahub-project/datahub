## Overview

GitLab hosts source files, documentation, and knowledge bases in git repositories. Learn more in the [official GitLab documentation](https://docs.gitlab.com/).

The DataHub `gitlab-documents` integration ingests markdown and text files from GitLab projects on GitLab.com or self-managed GitLab as Document entities. It can read one project, a list of projects, or every project in a group. Folder structure in each project is preserved as parent-child document relationships in DataHub.

## Concept Mapping

| Source Concept                                                       | DataHub Concept                                   | Notes                                                                                                                                                             |
| -------------------------------------------------------------------- | ------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Project (root)                                                       | Document                                          | Folder document named after the project; created when `create_repo_root_document: true` (default); for a single project, only if no `parent_document_urn` is set. |
| Project folder                                                       | Document                                          | Metadata-only folder document for each directory containing imported files; files nest beneath it.                                                                |
| Markdown / text file                                                 | Document                                          | Native (editable) or external (read-only) depending on config.                                                                                                    |
| Project + branch                                                     | Custom metadata                                   | Stored on documents for traceability.                                                                                                                             |
| OKF concept frontmatter (`type`, `owners`, `tags`, `glossary_terms`) | Document subtype, ownership, tags, glossary terms | Only when `enable_okf: true`. Owners must be emails or existing users; glossary terms must already exist.                                                         |
