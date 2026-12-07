---
title: What is Apache Ossie?
description: "Apache Ossie (incubating), formerly Open Semantic Interchange (OSI), is a YAML/JSON format for exchanging semantic models between BI, analytics, and AI tools, maintained at the Apache Software Foundation. As of December 7, 2026, it has no release yet: the current development version is 0.3.0.dev0, and the next planned release is 0.3.0-incubating."
---

# What is Apache Ossie?

Apache Ossie (incubating), formerly Open Semantic Interchange (OSI), is a YAML/JSON format for exchanging semantic models between BI, analytics, and AI tools, maintained at the [Apache Software Foundation](https://incubator.apache.org/projects/ossie.html). As of December 7, 2026, it has [no release yet](https://ossie.apache.org/downloads/): the current development version is `0.3.0.dev0`, and the next planned release is [`0.3.0-incubating`](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md).

A document describes one model: datasets, fields, relationships, metrics, and AI context. Its purpose is to carry those definitions between tools. The [core specification](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#semantic-model) defines the document format and its meaning. The [rename announcement](https://ossie.apache.org/updates/ossie-enters-apache-incubator/) explains the move from OSI to Ossie to avoid confusion with other projects using the acronym.

## At a glance

| Item                        | Checked state                                                                                                                                                                                                                                                                                                                                                                            |
| --------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Maintainer and stage        | Apache Software Foundation, incubating. The [status page](https://incubator.apache.org/projects/ossie.html) records entry on June 22, 2026; [Clutch](https://incubator.apache.org/clutch/ossie.html) lists June 19 as its start date. The [public announcement](https://ossie.apache.org/updates/ossie-enters-apache-incubator/) followed on July 10.                                    |
| License                     | [Apache License 2.0](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/LICENSE). Specification and documentation changed from CC BY 4.0 to Apache 2.0 on [June 16, 2026](https://github.com/apache/ossie/commit/9cfc1e8d1c7f907e734561a27de9cb3264034531); code was already Apache 2.0.                                                                      |
| Specification               | [Core spec](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md), [expression language](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/expression_language.md), and [specification layers](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec_layers.md). |
| Schema                      | [JSON Schema 2020-12, pinned snapshot](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json). Use the committed file; its `$id` is an identifier, not a downloadable schema URL.                                                                                                                                                    |
| Current development version | `0.3.0.dev0`, unreleased and mutable. Latest schema change: [December 2, 2026](https://github.com/apache/ossie/commit/43b84be42c242426cc7fb319607299b476ec0707).                                                                                                                                                                                                                         |
| Next planned release        | `0.3.0-incubating`; [no `0.2.0` release is planned](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md).                                                                                                                                                                                                                                 |

<!-- generated:checked start -->

Last checked against upstream: 2026-12-07, commit [`0d83b6dcdb5e958756524e91cdc99176821d365f`](https://github.com/apache/ossie/commit/0d83b6dcdb5e958756524e91cdc99176821d365f).

<!-- generated:checked end -->

## Versions and migration

Dates in this history use the upstream commit date, not the author date.

**Pin a commit as well as a version string.** The `0.1.1` label and both development labels changed under their own numbers. A tool using an earlier `0.3.0.dev0` snapshot can reject a document that passes the current schema, as the [development history](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md) shows. Check the schema your reader actually uses before migrating a file.

<!-- generated:versions start -->

| Version               | Period                                   | Status                       | Why                                                               | Defining commits                                                                                                                                                                                                                                                                                                                                                                  |
| --------------------- | ---------------------------------------- | ---------------------------- | ----------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| No label              | 2025-12-12–2026-02-13                    | Historical draft             | Text called itself 1.0; the first schema had no version property. | [30bce3d](https://github.com/apache/ossie/commit/30bce3d6ddd40fb7fcc52cf7ca29f390bd7c0be8) · [74a7f0a](https://github.com/apache/ossie/commit/74a7f0aaa773a99f19fc4b138b75c667e8845a1e)                                                                                                                                                                                           |
| 1.0                   | 2026-02-13–2026-03-09                    | Withdrawn number             | Renumbered to 0.1.1, not a stable release.                        | [22daadc](https://github.com/apache/ossie/commit/22daadce9f0c6445895f444034345f6991a44ddb) · [2af09b2](https://github.com/apache/ossie/commit/2af09b20b8ff5641c3780a9940dc0c94249ae1b3)                                                                                                                                                                                           |
| 0.1.1 / osi-0.1.1-rc1 | 2026-03-09–2026-05-19; RC tag 2026-05-19 | Release candidate only       | The tag is a candidate, not an ASF release.                       | [2af09b2](https://github.com/apache/ossie/commit/2af09b20b8ff5641c3780a9940dc0c94249ae1b3) · [faf5810](https://github.com/apache/ossie/commit/faf581054dcf7964d5fe0ceae7d6f415c8ce32a5)                                                                                                                                                                                           |
| 0.2.0.dev0            | 2026-05-19–2026-11-09                    | Abandoned development label  | Upstream says there will be no 0.2.0 release.                     | [3f22030](https://github.com/apache/ossie/commit/3f220303fd842157e4d2fed31b9380341f001fa5) · [21e849d](https://github.com/apache/ossie/commit/21e849da3bc207c03e79efa2a0f21b325fe3bf86)                                                                                                                                                                                           |
| 0.3.0.dev0            | 2026-11-09–2026-12-07 (last checked)     | Current development; mutable | Unreleased; incompatible changes retained the same label.         | [c1a3318](https://github.com/apache/ossie/commit/c1a33181c815852f059ce7986729612332240ff8) · [1b1ebb6](https://github.com/apache/ossie/commit/1b1ebb620c6a47a85ae126ad21001b7013708ebf) · [43b84be](https://github.com/apache/ossie/commit/43b84be42c242426cc7fb319607299b476ec0707) · [0d83b6d](https://github.com/apache/ossie/commit/0d83b6dcdb5e958756524e91cdc99176821d365f) |
| 0.3.0-incubating      | Planned; no date announced               | Planned release              | Named as the next planned release, not yet published.             | [c1a3318](https://github.com/apache/ossie/commit/c1a33181c815852f059ce7986729612332240ff8)                                                                                                                                                                                                                                                                                        |

<!-- generated:versions end -->

### No version label: December 2025 to February 2026

The [first spec text](https://github.com/apache/ossie/blob/30bce3d6ddd40fb7fcc52cf7ca29f390bd7c0be8/core-spec/spec.md) arrived on December 12, 2025 and called itself 1.0. The [first JSON Schema](https://github.com/apache/ossie/commit/74a7f0aaa773a99f19fc4b138b75c667e8845a1e), added January 30, 2026, had no document `version` property. This is historical draft material, not a released 1.0 artifact.

Migration from this shape to the next snapshot: add `version: "1.0"`, required by [22daadc](https://github.com/apache/ossie/commit/22daadce9f0c6445895f444034345f6991a44ddb). That number is itself withdrawn; use it only when working with that historical schema.

### 1.0: February 13 to March 9, 2026

[22daadc](https://github.com/apache/ossie/commit/22daadce9f0c6445895f444034345f6991a44ddb) made `version: "1.0"` mandatory. [2af09b2](https://github.com/apache/ossie/commit/2af09b20b8ff5641c3780a9940dc0c94249ae1b3) replaced it with `0.1.1` on March 9. The number was withdrawn, so a reference to “OSI 1.0” does not establish compatibility with today's format.

Migration from the unversioned schema: add the required version property. Migration onward to `0.1.1`: replace the version string; the [renumbering commit](https://github.com/apache/ossie/commit/2af09b20b8ff5641c3780a9940dc0c94249ae1b3) changed that constant, not the document wrapper.

### 0.1.1 and osi-0.1.1-rc1: March to May 2026

The label dates from [March 9](https://github.com/apache/ossie/commit/2af09b20b8ff5641c3780a9940dc0c94249ae1b3). The only tag is [`osi-0.1.1-rc1`](https://github.com/apache/ossie/blob/osi-0.1.1-rc1/core-spec/osi-schema.json), dated [May 19](https://github.com/apache/ossie/commit/faf581054dcf7964d5fe0ceae7d6f415c8ce32a5). It is a release candidate; the [downloads page](https://ossie.apache.org/downloads/) still lists no release. The spec's December 2025 “initial release” history entry dates the text, not a published `0.1.1` schema or ASF release.

The tagged schema requires a `semantic_model` array wrapper. Expressions use required `dialects` lists. Dialect and vendor names are closed enums; [057d2db](https://github.com/apache/ossie/commit/057d2db662ebc04a413ab72b4be19ebc515d23f9) added `MAQL` and `GOODDATA`. Extension `data` is a string. The `0.1.1` label also changed under its own number: that addition of `MAQL` and `GOODDATA` landed on April 20, 2026, after the March 9 renumbering.

Migration from `1.0`: change `version` to `"0.1.1"`. Keep the wrapper and use only names accepted by the [tagged schema](https://github.com/apache/ossie/blob/osi-0.1.1-rc1/core-spec/osi-schema.json). Do not flatten a file for this schema.

### 0.2.0.dev0: May 19 to November 9, 2026

This development line is abandoned: upstream says [there will be no 0.2.0 release](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md). Its [first snapshot](https://github.com/apache/ossie/commit/3f220303fd842157e4d2fed31b9380341f001fa5) kept the `0.1.1` shape and changed the version constant. Later commits broke compatibility **without changing `0.2.0.dev0`**:

- Remove root `dialects` and `vendors`: [2284fcb](https://github.com/apache/ossie/commit/2284fcb0ec5652eecc4e1987bd11c4c1741a3c8e). These keys had been [removed earlier](https://github.com/apache/ossie/commit/c2233f0255ba5ba2dbda1afb50e54f8302930a63) and then [reintroduced](https://github.com/apache/ossie/commit/c109cf5b0a06970a97599e8f7c2a72859822a3a4).
- Remove `semantic_model` and put the model at the root, one per document: [cc919e9](https://github.com/apache/ossie/commit/cc919e9e3818f5e0b798aa081345630d5af57b64).
- Reject empty identifiers ([938a439](https://github.com/apache/ossie/commit/938a439f0170abfe702952f6871f2221690becb5)) and empty primary or unique keys ([32c293c](https://github.com/apache/ossie/commit/32c293c79a80b0c11e01bd76357950284aeaf3f8)).
- Resolve keys, relationship columns, and metrics against declared fields, rather than warehouse columns: [7205e15](https://github.com/apache/ossie/commit/7205e15253ae3f340f8f191e978685006f5fa72d). This changed interpretation without adding a schema field.
- Add portable `expression.sql`, accept open dialect names, and require nonempty dialect expressions: [a498fce](https://github.com/apache/ossie/commit/a498fce5455dcc209605cdbb30b21e47068ff15e).

Other additions were open vendor strings ([7e984cb](https://github.com/apache/ossie/commit/7e984cb15815e4c9efc5885aa753163afb83106d)), `datatype` on fields and metrics ([6c31730](https://github.com/apache/ossie/commit/6c3173054f2b0556bd7bedbb3f204ee5712f1600)), `OSSIE_SQL_2026` ([be2c73f](https://github.com/apache/ossie/commit/be2c73ff79dfeb39791807947bbf5989e9e00b83)), dataset metrics ([fae8f41](https://github.com/apache/ossie/commit/fae8f416babfe9c996591bccf9515ecac482cc7e)), and `source.column` in those metrics ([21e849d](https://github.com/apache/ossie/commit/21e849da3bc207c03e79efa2a0f21b325fe3bf86)). The schema filename changed from `osi-schema.json` to `ossie-schema.json` in [c02409c](https://github.com/apache/ossie/commit/c02409cf746e0150ed4134185e3d9ac93fdca143).

The `datatype` commit also reframed `dimension.is_time` as a temporal-role marker independent of data type. When omitted, it defaults to `true` for `Date`, `Time`, `DateTime`, and `DateTimeTz`, and `false` otherwise. An explicit value takes precedence: an integer year can set `is_time: true`, while an audit timestamp can set `is_time: false`. Consumers should not infer a scalar type from `is_time: true` alone.

To migrate a `0.1.1` file to the final `0.2.0.dev0` shape:

1. Change the version string. Remove root dialect/vendor catalogs.
2. Unwrap a single model. Split a multi-model wrapper into separate documents.
3. Supply nonempty names and keys. Declare every field used by a key or relationship.
4. Qualify model metric field references as `dataset.field`. Prefer `expression.sql` for portable expressions.

These steps also apply to early wrapped `0.2.0.dev0` files. The [last pinned snapshot before the version bump](https://github.com/apache/ossie/blob/21e849da3bc207c03e79efa2a0f21b325fe3bf86/core-spec/ossie-schema.json) still uses `custom_extensions` and `expression.dialects`.

### 0.3.0.dev0: November 9, 2026 to the last check

This is the current, unreleased development label. [c1a3318](https://github.com/apache/ossie/commit/c1a33181c815852f059ce7986729612332240ff8) changed the constant from `0.2.0.dev0`. It has since changed **under the same number**:

- [08d2ad3](https://github.com/apache/ossie/commit/08d2ad3ad338cf1c3ab4abf5384df2312ef72764): rename `custom_extensions` to `nonportable_extensions` and change extension `data` from a string to an object. The old shape fails validation.
- [6deb2fb](https://github.com/apache/ossie/commit/6deb2fbadd569d2352433d961eb22fa26667d24c): reject repeated fields in primary and unique keys. Case-insensitive duplicates also violate the spec.
- [35a2ea3](https://github.com/apache/ossie/commit/35a2ea37e0d852a4da142344f743e5e6981d0598): rename `expression.dialects` to `nonportable_dialects`. There is no alias for the old key.
- [5eb0523](https://github.com/apache/ossie/commit/5eb052343d076de998131a14b3a7a5f759e21a7f) and [1b1ebb6](https://github.com/apache/ossie/commit/1b1ebb620c6a47a85ae126ad21001b7013708ebf): allow `AGG(dataset.metric)` in model metrics and `AGG(source.measure)` in dataset metrics.
- [31400fe](https://github.com/apache/ossie/commit/31400fe842ef71dda161ffb39600fdbb7ca0218c): add relationship `cardinality`.
- [43b84be](https://github.com/apache/ossie/commit/43b84be42c242426cc7fb319607299b476ec0707): add `display_name` and `extended_metadata` to fields and metrics.

To migrate the final `0.2.0.dev0` shape to the pinned current schema:

1. Change `version` to `"0.3.0.dev0"`.
2. Rename extension arrays everywhere. Parse string extension payloads into objects and quote strings that YAML might otherwise interpret as dates or other scalar types.
3. Remove duplicate key fields, comparing names without case sensitivity.
4. Move portable expressions to `sql`; rename remaining `dialects` lists to `nonportable_dialects`.
5. Add presentation metadata or explicit cardinality only when the target reader supports them.

For an older `0.3.0.dev0` file, start at the first change missing from its pinned commit. A reader pinned to [1b1ebb6](https://github.com/apache/ossie/blob/1b1ebb620c6a47a85ae126ad21001b7013708ebf/core-spec/ossie-schema.json), for example, rejects the later `cardinality`, `display_name`, and `extended_metadata` keys and expects `dialects` rather than `nonportable_dialects`.

### 0.3.0-incubating: planned

The [version-bump decision](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md) names `0.3.0-incubating` as the next planned release. It provides no release date. There is no released schema to migrate to yet: keep the development label and a commit pin until upstream publishes the artifact and its migration rules.

## A minimal valid example

This small model declares one field and a model-scoped metric that reads it. CI validates the YAML below against the schema at [`43b84be`](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json) and checks that the page matches the example source. This is a **JSON Schema check**; it does not execute queries or run upstream's semantic validator.

<!-- generated:minimal start -->

```yaml
version: "0.3.0.dev0"
name: sales
datasets:
  - name: orders
    source: analytics.public.orders
    fields:
      - name: order_id
        expression:
          sql: order_id
metrics:
  - name: order_count
    expression:
      sql: COUNT(orders.order_id)
      nonportable_dialects:
        - dialect: ANSI_SQL
          expression: COUNT(orders.order_id)
```

<!-- generated:minimal end -->

## Which examples pass which schemas

The current example includes an optional nonportable dialect alongside portable SQL to expose the dialect-key rename. The generator validates each separate example file against every pinned schema below. A cell says “Only the version string differs” when that is the sole error. Otherwise it shows the first structural error and notes a version mismatch when present; later errors may remain. These are structural checks, not tests of query semantics. The `0.2.0.dev0` columns expose the change from a wrapped model to root-level properties; the `0.3.0.dev0` columns accept different expression keys despite sharing a version string.

<!-- generated:matrix start -->

| Example file                       | [0.1.1@faf5810](https://github.com/apache/ossie/blob/faf581054dcf7964d5fe0ceae7d6f415c8ce32a5/core-spec/osi-schema.json) | [0.2.0.dev0@3f22030](https://github.com/apache/ossie/blob/3f220303fd842157e4d2fed31b9380341f001fa5/core-spec/osi-schema.json) | [0.2.0.dev0@21e849d](https://github.com/apache/ossie/blob/21e849da3bc207c03e79efa2a0f21b325fe3bf86/core-spec/ossie-schema.json) | [0.3.0.dev0@c1a3318](https://github.com/apache/ossie/blob/c1a33181c815852f059ce7986729612332240ff8/core-spec/ossie-schema.json) | [0.3.0.dev0@1b1ebb6](https://github.com/apache/ossie/blob/1b1ebb620c6a47a85ae126ad21001b7013708ebf/core-spec/ossie-schema.json) | [0.3.0.dev0@43b84be](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json) |
| ---------------------------------- | ------------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `minimal.yaml`                     | Fail: Document: missing `semantic_model` (and the version string)                                                        | Fail: Document: missing `semantic_model` (and the version string)                                                             | Fail: metrics.0.expression: unknown key `nonportable_dialects` (and the version string)                                         | Fail: metrics.0.expression: unknown key `nonportable_dialects`                                                                  | Fail: metrics.0.expression: unknown key `nonportable_dialects`                                                                  | Pass                                                                                                                            |
| `wrapped-0.1.1.yaml`               | Pass                                                                                                                     | Only the version string differs                                                                                               | Fail: Document: missing `name` (and the version string)                                                                         | Fail: Document: missing `name` (and the version string)                                                                         | Fail: Document: missing `name` (and the version string)                                                                         | Fail: Document: missing `name` (and the version string)                                                                         |
| `dialects-0.2.0.dev0.yaml`         | Fail: Document: missing `semantic_model` (and the version string)                                                        | Fail: Document: missing `semantic_model`                                                                                      | Pass                                                                                                                            | Only the version string differs                                                                                                 | Only the version string differs                                                                                                 | Fail: datasets.0.fields.0.expression: needs `sql` or `nonportable_dialects` (and the version string)                            |
| `string-extension-0.3.0.dev0.yaml` | Fail: Document: missing `semantic_model` (and the version string)                                                        | Fail: Document: missing `semantic_model` (and the version string)                                                             | Only the version string differs                                                                                                 | Pass                                                                                                                            | Fail: Document: unknown key `custom_extensions`                                                                                 | Fail: Document: unknown key `custom_extensions`                                                                                 |

<!-- generated:matrix end -->

## The format at `0.3.0.dev0` (pinned commit)

Generated from the [current pinned schema, `43b84be`](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json). Required means required when the containing object is present. Enum lists are closed; schema examples do not restrict allowed values. The object rules state whether extra keys are allowed. Specification rules such as name resolution still apply.

<!-- generated:reference start -->

### Document

Requires `version`, `name`, `datasets`; no other keys.

The schema keeps an internal `SemanticModel` definition for the same model properties.

| Field                    | Required | Type in plain words                | Allowed values         |
| ------------------------ | -------- | ---------------------------------- | ---------------------- |
| `version`                | Yes      | text                               | must be `"0.3.0.dev0"` |
| `name`                   | Yes      | text                               | not empty              |
| `description`            | No       | text                               | —                      |
| `ai_context`             | No       | exactly one of: (text) or (object) | —                      |
| `datasets`               | Yes      | list of `Dataset`                  | at least 1 item        |
| `relationships`          | No       | list of `Relationship`             | —                      |
| `metrics`                | No       | list of `Metric`                   | —                      |
| `nonportable_extensions` | No       | list of `NonportableExtension`     | —                      |

### AIContext

May be text or the object below. Other keys allowed.

| Field          | Required | Type in plain words | Allowed values |
| -------------- | -------- | ------------------- | -------------- |
| `instructions` | No       | text                | —              |
| `synonyms`     | No       | list of text        | —              |
| `examples`     | No       | list of text        | —              |

### NonportableExtension

Requires `vendor_name`, `data`; no other keys.

| Field         | Required | Type in plain words | Allowed values |
| ------------- | -------- | ------------------- | -------------- |
| `vendor_name` | Yes      | text                | not empty      |
| `data`        | Yes      | object              | —              |

### DialectExpression

Requires `dialect`, `expression`; no other keys.

| Field        | Required | Type in plain words | Allowed values |
| ------------ | -------- | ------------------- | -------------- |
| `dialect`    | Yes      | text                | not empty      |
| `expression` | Yes      | text                | not empty      |

### Expression

No other keys; needs `sql` or `nonportable_dialects`.

| Field                  | Required | Type in plain words         | Allowed values  |
| ---------------------- | -------- | --------------------------- | --------------- |
| `sql`                  | No       | text                        | not empty       |
| `nonportable_dialects` | No       | list of `DialectExpression` | at least 1 item |

### FieldExtendedMetadata

No other keys.

| Field                      | Required | Type in plain words | Allowed values                                                                                       |
| -------------------------- | -------- | ------------------- | ---------------------------------------------------------------------------------------------------- |
| `default_aggregation`      | No       | text                | one of `sum`, `avg`, `min`, `max`, `count`, `count_distinct`, `median`, `stddev`, `variance`, `none` |
| `default_time_granularity` | No       | text                | one of `day`, `week`, `month`, `quarter`, `year`, `auto`                                             |
| `hidden`                   | No       | true or false       | —                                                                                                    |
| `group_labels`             | No       | list of text        | —                                                                                                    |

### MetricExtendedMetadata

No other keys.

| Field               | Required | Type in plain words | Allowed values                                          |
| ------------------- | -------- | ------------------- | ------------------------------------------------------- |
| `desired_direction` | No       | text                | one of `higher_is_better`, `lower_is_better`, `neutral` |
| `hidden`            | No       | true or false       | —                                                       |
| `group_labels`      | No       | list of text        | —                                                       |

### Dimension

No other keys.

| Field     | Required | Type in plain words | Allowed values |
| --------- | -------- | ------------------- | -------------- |
| `is_time` | No       | true or false       | —              |

### Field

Requires `name`, `expression`; no other keys.

| Field                    | Required | Type in plain words                | Allowed values                                                                                                |
| ------------------------ | -------- | ---------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `name`                   | Yes      | text                               | not empty                                                                                                     |
| `expression`             | Yes      | `Expression` object                | —                                                                                                             |
| `dimension`              | No       | `Dimension` object                 | —                                                                                                             |
| `label`                  | No       | text                               | —                                                                                                             |
| `display_name`           | No       | text                               | —                                                                                                             |
| `description`            | No       | text                               | —                                                                                                             |
| `datatype`               | No       | text                               | one of `String`, `Integer`, `Decimal`, `Float`, `Boolean`, `Date`, `Time`, `DateTime`, `DateTimeTz`, `Opaque` |
| `ai_context`             | No       | exactly one of: (text) or (object) | —                                                                                                             |
| `extended_metadata`      | No       | `FieldExtendedMetadata` object     | —                                                                                                             |
| `nonportable_extensions` | No       | list of `NonportableExtension`     | —                                                                                                             |

### Dataset

Requires `name`, `source`; no other keys.

| Field                    | Required | Type in plain words                                 | Allowed values              |
| ------------------------ | -------- | --------------------------------------------------- | --------------------------- |
| `name`                   | Yes      | text                                                | not empty                   |
| `source`                 | Yes      | text                                                | not empty                   |
| `primary_key`            | No       | list of text                                        | at least 1 item; no repeats |
| `unique_keys`            | No       | list of (list of text; at least 1 item; no repeats) | at least 1 item             |
| `description`            | No       | text                                                | —                           |
| `ai_context`             | No       | exactly one of: (text) or (object)                  | —                           |
| `fields`                 | No       | list of `Field`                                     | —                           |
| `metrics`                | No       | list of `Metric`                                    | —                           |
| `nonportable_extensions` | No       | list of `NonportableExtension`                      | —                           |

### Relationship

Requires `name`, `from`, `to`, `from_columns`, `to_columns`; no other keys.

| Field                    | Required | Type in plain words                | Allowed values                              |
| ------------------------ | -------- | ---------------------------------- | ------------------------------------------- |
| `name`                   | Yes      | text                               | not empty                                   |
| `from`                   | Yes      | text                               | not empty                                   |
| `to`                     | Yes      | text                               | not empty                                   |
| `from_columns`           | Yes      | list of text                       | at least 1 item                             |
| `to_columns`             | Yes      | list of text                       | at least 1 item                             |
| `cardinality`            | No       | text                               | one of `ManyToOne`, `OneToOne`, `OneToMany` |
| `ai_context`             | No       | exactly one of: (text) or (object) | —                                           |
| `nonportable_extensions` | No       | list of `NonportableExtension`     | —                                           |

### Metric

Requires `name`, `expression`; no other keys.

| Field                    | Required | Type in plain words                | Allowed values                                                                                                |
| ------------------------ | -------- | ---------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `name`                   | Yes      | text                               | not empty                                                                                                     |
| `expression`             | Yes      | `Expression` object                | —                                                                                                             |
| `display_name`           | No       | text                               | —                                                                                                             |
| `description`            | No       | text                               | —                                                                                                             |
| `datatype`               | No       | text                               | one of `String`, `Integer`, `Decimal`, `Float`, `Boolean`, `Date`, `Time`, `DateTime`, `DateTimeTz`, `Opaque` |
| `ai_context`             | No       | exactly one of: (text) or (object) | —                                                                                                             |
| `extended_metadata`      | No       | `MetricExtendedMetadata` object    | —                                                                                                             |
| `nonportable_extensions` | No       | list of `NonportableExtension`     | —                                                                                                             |

<!-- generated:reference end -->

## What changed, field by field

The tables below come from the pinned JSON Schemas. `Document` means the root; other names are schema definitions. `Absent` means that the property or definition did not exist. The generator compares validation rules, including required fields, enums, and array constraints, and ignores descriptions and examples. Semantic changes such as field name resolution also require the [specification history](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md).

Breaking rows come first: removed fields, new requirements, narrowed rules, and replacement keys beside removals. Added rows contain optional additions and widened rules. Renames combine an unambiguous removed key and added key in the same object with the same rule, accounting for renamed definition references. Definition renames can also retain their properties while changing a child rule. A whole-definition row covers its child fields. The schema diff cannot infer every semantic rename. Use the pinned links on each “Schemas:” line for the exact validation constraints.

<!-- generated:fields start -->

### unversioned@74a7f0a → 1.0@22daadc

Schemas: [unversioned @74a7f0a](https://github.com/apache/ossie/blob/74a7f0aaa773a99f19fc4b138b75c667e8845a1e/core-spec/osi-schema.json) → [1.0 @22daadc](https://github.com/apache/ossie/blob/22daadce9f0c6445895f444034345f6991a44ddb/core-spec/osi-schema.json).

#### Breaking

| Field or definition | Before                                           | After                                                       |
| ------------------- | ------------------------------------------------ | ----------------------------------------------------------- |
| `Document`          | object; requires `semantic_model`; no other keys | object; requires `version`, `semantic_model`; no other keys |
| `Document.version`  | Absent                                           | must be `"1.0"`                                             |

#### Added

None.

### 1.0@22daadc → 0.1.1@faf5810

Schemas: [1.0 @22daadc](https://github.com/apache/ossie/blob/22daadce9f0c6445895f444034345f6991a44ddb/core-spec/osi-schema.json) → [0.1.1 @faf5810](https://github.com/apache/ossie/blob/faf581054dcf7964d5fe0ceae7d6f415c8ce32a5/core-spec/osi-schema.json).

#### Breaking

| Field or definition | Before          | After             |
| ------------------- | --------------- | ----------------- |
| `Document.version`  | must be `"1.0"` | must be `"0.1.1"` |

#### Added

| Field or definition | Before                                                          | After                                                                       |
| ------------------- | --------------------------------------------------------------- | --------------------------------------------------------------------------- |
| `Dialect`           | one of `ANSI_SQL`, `SNOWFLAKE`, `MDX`, `TABLEAU`, `DATABRICKS`  | one of `ANSI_SQL`, `SNOWFLAKE`, `MDX`, `TABLEAU`, `DATABRICKS`, `MAQL`      |
| `Vendor`            | one of `COMMON`, `SNOWFLAKE`, `SALESFORCE`, `DBT`, `DATABRICKS` | one of `COMMON`, `SNOWFLAKE`, `SALESFORCE`, `DBT`, `DATABRICKS`, `GOODDATA` |

### 0.1.1@faf5810 → 0.2.0.dev0@3f22030

Schemas: [0.1.1 @faf5810](https://github.com/apache/ossie/blob/faf581054dcf7964d5fe0ceae7d6f415c8ce32a5/core-spec/osi-schema.json) → [0.2.0.dev0 @3f22030](https://github.com/apache/ossie/blob/3f220303fd842157e4d2fed31b9380341f001fa5/core-spec/osi-schema.json).

#### Breaking

| Field or definition | Before            | After                  |
| ------------------- | ----------------- | ---------------------- |
| `Document.version`  | must be `"0.1.1"` | must be `"0.2.0.dev0"` |

#### Added

None.

### 0.2.0.dev0@3f22030 → 0.2.0.dev0@21e849d

Schemas: [0.2.0.dev0 @3f22030](https://github.com/apache/ossie/blob/3f220303fd842157e4d2fed31b9380341f001fa5/core-spec/osi-schema.json) → [0.2.0.dev0 @21e849d](https://github.com/apache/ossie/blob/21e849da3bc207c03e79efa2a0f21b325fe3bf86/core-spec/ossie-schema.json).

#### Breaking

| Field or definition            | Before                                                      | After                                                         |
| ------------------------------ | ----------------------------------------------------------- | ------------------------------------------------------------- |
| `Dataset.name`                 | text                                                        | text, not empty                                               |
| `Dataset.primary_key`          | list of text                                                | list of text; at least 1 item                                 |
| `Dataset.source`               | text                                                        | text, not empty                                               |
| `Dataset.unique_keys`          | list of list of text                                        | list of (list of text; at least 1 item); at least 1 item      |
| `DialectExpression.expression` | text                                                        | text, not empty                                               |
| `Document`                     | object; requires `version`, `semantic_model`; no other keys | object; requires `version`, `name`, `datasets`; no other keys |
| `Document.ai_context`          | Absent                                                      | exactly one of: (text) or (object; other keys allowed)        |
| `Document.custom_extensions`   | Absent                                                      | list of `CustomExtension`                                     |
| `Document.datasets`            | Absent                                                      | list of `Dataset`; at least 1 item                            |
| `Document.description`         | Absent                                                      | text                                                          |
| `Document.dialects`            | list of `Dialect`                                           | Absent                                                        |
| `Document.metrics`             | Absent                                                      | list of `Metric`                                              |
| `Document.name`                | Absent                                                      | text, not empty                                               |
| `Document.relationships`       | Absent                                                      | list of `Relationship`                                        |
| `Document.semantic_model`      | list of `SemanticModel`                                     | Absent                                                        |
| `Document.vendors`             | list of `Vendor`                                            | Absent                                                        |
| `Field.name`                   | text                                                        | text, not empty                                               |
| `Metric.name`                  | text                                                        | text, not empty                                               |
| `Relationship.from`            | text                                                        | text, not empty                                               |
| `Relationship.name`            | text                                                        | text, not empty                                               |
| `Relationship.to`              | text                                                        | text, not empty                                               |
| `SemanticModel.name`           | text                                                        | text, not empty                                               |

#### Added

| Field or definition | Before                                                                      | After                                                                                                         |
| ------------------- | --------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `DataType`          | Absent                                                                      | one of `String`, `Integer`, `Decimal`, `Float`, `Boolean`, `Date`, `Time`, `DateTime`, `DateTimeTz`, `Opaque` |
| `Dataset.metrics`   | Absent                                                                      | list of `Metric`                                                                                              |
| `Dialect`           | one of `ANSI_SQL`, `SNOWFLAKE`, `MDX`, `TABLEAU`, `DATABRICKS`, `MAQL`      | text, not empty                                                                                               |
| `Expression`        | object; requires `dialects`; no other keys                                  | object; no other keys; needs `sql` or `dialects`                                                              |
| `Expression.sql`    | Absent                                                                      | text, not empty                                                                                               |
| `Field.datatype`    | Absent                                                                      | `DataType`                                                                                                    |
| `Metric.datatype`   | Absent                                                                      | `DataType`                                                                                                    |
| `Vendor`            | one of `COMMON`, `SNOWFLAKE`, `SALESFORCE`, `DBT`, `DATABRICKS`, `GOODDATA` | text, not empty                                                                                               |

### 0.2.0.dev0@21e849d → 0.3.0.dev0@c1a3318

Schemas: [0.2.0.dev0 @21e849d](https://github.com/apache/ossie/blob/21e849da3bc207c03e79efa2a0f21b325fe3bf86/core-spec/ossie-schema.json) → [0.3.0.dev0 @c1a3318](https://github.com/apache/ossie/blob/c1a33181c815852f059ce7986729612332240ff8/core-spec/ossie-schema.json).

#### Breaking

| Field or definition | Before                 | After                  |
| ------------------- | ---------------------- | ---------------------- |
| `Document.version`  | must be `"0.2.0.dev0"` | must be `"0.3.0.dev0"` |

#### Added

None.

### 0.3.0.dev0@c1a3318 → 0.3.0.dev0@1b1ebb6

Schemas: [0.3.0.dev0 @c1a3318](https://github.com/apache/ossie/blob/c1a33181c815852f059ce7986729612332240ff8/core-spec/ossie-schema.json) → [0.3.0.dev0 @1b1ebb6](https://github.com/apache/ossie/blob/1b1ebb620c6a47a85ae126ad21001b7013708ebf/core-spec/ossie-schema.json).

#### Breaking

| Field or definition                                                                | Before                                                                                               | After                                                                                                  |
| ---------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| Renamed `CustomExtension` → `NonportableExtension`                                 | object; requires `vendor_name`, `data`; no other keys; fields: `vendor_name`: `Vendor`, `data`: text | object; requires `vendor_name`, `data`; no other keys; fields: `vendor_name`: `Vendor`, `data`: object |
| Renamed `Dataset.custom_extensions` → `Dataset.nonportable_extensions`             | list of `CustomExtension`                                                                            | list of `NonportableExtension`                                                                         |
| Renamed `Document.custom_extensions` → `Document.nonportable_extensions`           | list of `CustomExtension`                                                                            | list of `NonportableExtension`                                                                         |
| Renamed `Field.custom_extensions` → `Field.nonportable_extensions`                 | list of `CustomExtension`                                                                            | list of `NonportableExtension`                                                                         |
| Renamed `Metric.custom_extensions` → `Metric.nonportable_extensions`               | list of `CustomExtension`                                                                            | list of `NonportableExtension`                                                                         |
| Renamed `Relationship.custom_extensions` → `Relationship.nonportable_extensions`   | list of `CustomExtension`                                                                            | list of `NonportableExtension`                                                                         |
| Renamed `SemanticModel.custom_extensions` → `SemanticModel.nonportable_extensions` | list of `CustomExtension`                                                                            | list of `NonportableExtension`                                                                         |
| `Dataset.primary_key`                                                              | list of text; at least 1 item                                                                        | list of text; at least 1 item; no repeats                                                              |
| `Dataset.unique_keys`                                                              | list of (list of text; at least 1 item); at least 1 item                                             | list of (list of text; at least 1 item; no repeats); at least 1 item                                   |

#### Added

None.

### 0.3.0.dev0@1b1ebb6 → 0.3.0.dev0@43b84be

Schemas: [0.3.0.dev0 @1b1ebb6](https://github.com/apache/ossie/blob/1b1ebb620c6a47a85ae126ad21001b7013708ebf/core-spec/ossie-schema.json) → [0.3.0.dev0 @43b84be](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json).

#### Breaking

| Field or definition                                               | Before                                           | After                                                        |
| ----------------------------------------------------------------- | ------------------------------------------------ | ------------------------------------------------------------ |
| Renamed `Expression.dialects` → `Expression.nonportable_dialects` | list of `DialectExpression`; at least 1 item     | list of `DialectExpression`; at least 1 item                 |
| `Expression`                                                      | object; no other keys; needs `sql` or `dialects` | object; no other keys; needs `sql` or `nonportable_dialects` |

#### Added

| Field or definition        | Before | After                                                                                                                                                                                   |
| -------------------------- | ------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `Cardinality`              | Absent | one of `ManyToOne`, `OneToOne`, `OneToMany`                                                                                                                                             |
| `DefaultAggregation`       | Absent | one of `sum`, `avg`, `min`, `max`, `count`, `count_distinct`, `median`, `stddev`, `variance`, `none`                                                                                    |
| `DefaultTimeGranularity`   | Absent | one of `day`, `week`, `month`, `quarter`, `year`, `auto`                                                                                                                                |
| `DesiredDirection`         | Absent | one of `higher_is_better`, `lower_is_better`, `neutral`                                                                                                                                 |
| `FieldExtendedMetadata`    | Absent | object; no other keys; fields: `default_aggregation`: `DefaultAggregation`, `default_time_granularity`: `DefaultTimeGranularity`, `hidden`: true or false, `group_labels`: list of text |
| `MetricExtendedMetadata`   | Absent | object; no other keys; fields: `desired_direction`: `DesiredDirection`, `hidden`: true or false, `group_labels`: list of text                                                           |
| `Field.display_name`       | Absent | text                                                                                                                                                                                    |
| `Field.extended_metadata`  | Absent | `FieldExtendedMetadata`                                                                                                                                                                 |
| `Metric.display_name`      | Absent | text                                                                                                                                                                                    |
| `Metric.extended_metadata` | Absent | `MetricExtendedMetadata`                                                                                                                                                                |
| `Relationship.cardinality` | Absent | `Cardinality`                                                                                                                                                                           |

<!-- generated:fields end -->

## Concepts people get wrong

### Fields and source columns have different scopes

A field expression reads source columns. Keys, relationship `from_columns`/`to_columns`, and model metrics read **declared fields**. A dataset with no fields exposes nothing to those constructs. A field can therefore rename or transform a source column without making the original source name visible above the dataset. See [name resolution](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#name-resolution).

### Metrics can live at two levels

| Scope                          | Field and measure references                                                                                                                    |
| ------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| Model `metrics[]`              | Use qualified `dataset.field` names. `AGG(dataset.metric)` evaluates a dataset metric.                                                          |
| Dataset `datasets[].metrics[]` | Bare names resolve to the dataset's fields. `source.column` reads its source column directly. `AGG(source.measure)` evaluates a source measure. |

`source.amount` always names the source column, even if a field is called `amount`. Declaring a field named `source` blocks source-column references in that dataset's metrics. See [metric scoping](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#metric-scoping).

### Portable expressions have a defined language

`expression.sql` uses [`OSSIE_SQL_2026`](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/expression_language.md). It defines rules beyond SQL syntax, including true division and rounding ties away from zero. Other dialects in `nonportable_dialects` are opaque to Ossie and may be ignored. When both `sql` and an `OSSIE_SQL_2026` dialect entry exist, `sql` wins. See the [expression object](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#expression-object).

### Cardinality defaults to ManyToOne

An omitted `cardinality` means `ManyToOne`. `OneToMany` and `OneToOne` are also supported; `ManyToMany` is not. Cardinality is informational: it does not establish referential integrity, join type, or filter propagation. See [cardinality](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#cardinality).

### Extensions do not supply portable behavior

Core semantics must not depend on `nonportable_extensions`. Consumers must preserve extension data they do not understand. Payloads must be JSON-representable objects, and vendor names are open strings. `ai_context` also allows extra object keys. See [non-portable extensions](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#non-portable-extensions) and [AI context](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#ai-context-structure).

## Common mistakes

A schema validates document structure; it cannot enforce all [spec rules](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md). Upstream's [validator source](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/validation/validate.py) contains additional checks for names, references, relationship arity, and extension data. The results below refer to the pinned current schema, except where a historical schema is named.

| Mistake                                                                                     | Schema result                                                           | Rule and correction                                                                                                                                                                                                                                                                   |
| ------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Keep `semantic_model: [...]` in a current file                                              | Fails                                                                   | [One model per document](https://github.com/apache/ossie/commit/cc919e9e3818f5e0b798aa081345630d5af57b64): unwrap it.                                                                                                                                                                 |
| Use `dialects`, `custom_extensions`, string extension `data`, or an empty expression object | Fails                                                                   | [Expression](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json#L113) and [extension](https://github.com/apache/ossie/commit/08d2ad3ad338cf1c3ab4abf5384df2312ef72764) rules require the current shapes.                       |
| Put `version: "0.1.1"` on a flat document                                                   | Fails both the tagged 0.1.1 schema and the current schema               | The [tagged schema](https://github.com/apache/ossie/blob/osi-0.1.1-rc1/core-spec/osi-schema.json) requires a wrapper; the current schema requires `0.3.0.dev0`. A tool's accepted shape may differ.                                                                                   |
| Set `cardinality: ManyToMany`                                                               | Fails                                                                   | The [cardinality enum](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json) has only three values.                                                                                                                              |
| Put `desired_direction` in a field's `extended_metadata`                                    | Fails                                                                   | It is [metric-only metadata](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/extended_metadata.md).                                                                                                                                           |
| Repeat an identical key field                                                               | Fails                                                                   | [Unique key entries](https://github.com/apache/ossie/commit/6deb2fbadd569d2352433d961eb22fa26667d24c) are required.                                                                                                                                                                   |
| Use `primary_key: [order_id, ORDER_ID]`                                                     | Passes schema; violates spec                                            | Schema `uniqueItems` compares strings case-sensitively; [name resolution](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#name-resolution) does not. Keep one reference.                                                              |
| Give `from_columns` and `to_columns` different lengths                                      | Passes schema; violates spec                                            | [Relationship rules](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#important-notes) require equal arity.                                                                                                                            |
| Declare two datasets with the same name                                                     | Passes schema; violates spec                                            | Dataset names must be unique under [name resolution](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#name-resolution).                                                                                                                |
| Reference a missing dataset or field                                                        | Passes schema; violates spec                                            | [Name resolution](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#name-resolution) requires references to resolve. Declare the field and qualify model metric references.                                                             |
| Leave a YAML date unquoted in extension `data`                                              | May pass stock JSON Schema validation after YAML loading; violates spec | [JSON representability](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#json-representability) excludes date objects and non-finite numbers. Quote date strings. This page's example check rejects non-JSON values before validation. |

## Who reads and writes it today

As documented on **December 7, 2026**. These are documented interfaces and constraints, not results of live product integration tests.

| Tool                     | Reads or writes                                        | Documented version and shape                                                                      | Limits and source                                                                                                                                                                                                                                                                                                                                                                                           |
| ------------------------ | ------------------------------------------------------ | ------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Snowflake semantic views | Imports and exports Ossie YAML                         | Import accepts `0.1.1` but documents a flat root, unlike the upstream 0.1.1 wrapper               | Import reads `SNOWFLAKE` or `ANSI_SQL` dialect expressions and skips unsupported expressions, including the portable `sql` form. See [import documentation](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml) and [export documentation](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_read_ossie_yaml_from_semantic_view). |
| dbt 1.12                 | Reads models from `osi/`; produces `osi_document.json` | Documents `0.1.0` or `0.1.1`, with a `semantic_model` wrapper                                     | Unsupported constructs produce warning I078. No upstream schema in the pinned history uses `0.1.0`. See [dbt Ossie models](https://docs.getdbt.com/docs/build/ossie-semantic-models).                                                                                                                                                                                                                       |
| apache/ossie-converters  | Provides converters between Ossie and vendor formats   | No single accepted version established here; inspect the chosen converter and its pinned revision | Converters live in a [separate repository](https://github.com/apache/ossie-converters), linked by the [upstream roadmap](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/ROADMAP.md). Availability is not proof that every converter follows the latest schema.                                                                                                               |

The documented dbt version labels and wrapper, Snowflake's flat `0.1.1` example, and the current upstream schema do not describe one common valid file. Keep the [upstream schema](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json) and each reader's contract distinct when testing an exchange.

## How it compares

Ossie defines an interchange format and portable expression semantics. A format does not by itself execute a query. Its [layer documents](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec_layers.md) distinguish the document from the relational and wide-table query interfaces.

| Compared with            | Practical distinction                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| MetricFlow               | [MetricFlow](https://docs.getdbt.com/docs/build/about-metricflow) is dbt Labs' SQL query generation tool: it reads YAML semantic models and metrics, constructs SQL, and supports querying them through MetricFlow commands. Since dbt 1.12, it also accepts Ossie documents as an alternative model input.                                                                                                                                                                                                                                                                           |
| LookML                   | [LookML](https://cloud.google.com/looker/docs/what-is-lookml) is Google Cloud Looker's semantic modeling language, stored in project files such as `.model.lkml` and `.view.lkml`. Looker translates models written in that language into SQL, executes it against the database, and returns results.                                                                                                                                                                                                                                                                                 |
| Cube                     | [Cube](https://docs.cube.dev/docs/introduction) is an analytics platform with a semantic layer that validates queries and sends them to the warehouse; its [model files use YAML or JavaScript](https://docs.cube.dev/docs/data-modeling/concepts/syntax). Its [Ossie integration](https://docs.cube.dev/docs/integrations/apache-ossie), currently in preview, converts models in both directions; the [historical upstream converter guide](https://github.com/apache/ossie/blob/32c293c79a80b0c11e01bd76357950284aeaf3f8/converters/cube/README.md) describes the earlier mapping. |
| Snowflake semantic views | A [Snowflake semantic view](https://docs.snowflake.com/en/user-guide/views-semantic/overview) is a schema-level database object that you can query with `SELECT`, defined through SQL or Snowflake's UI. Snowflake also [imports](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml) and [exports](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_read_ossie_yaml_from_semantic_view) that object's model through Ossie YAML.                                                                           |

## What's next

The [primary change log](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md) names `0.3.0-incubating` as the next planned release. The [roadmap](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/ROADMAP.md) lists metric semantics and core modeling, and catalog integration and semantic services, as working-group areas. These describe ongoing work, not a release schedule or a guarantee of particular fields.

Beyond the core document, upstream has [Layer 2 relational semantics](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/relational_semantics.md), [Layer 3 wide-table semantics](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/wide_table_semantics.md), and an [ontology specification](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/ontology/ontology.md). They are separate specifications rather than extra core-schema fields.

## Using it with DataHub

DataHub has Metric and Semantic Model entities shaped after Ossie. See [Metrics and Semantic Models](../features/feature-guides/metrics-and-semantic-models.md) for the feature and [Ossie compatibility](../features/feature-guides/ossie-compatibility.md) for its field mapping. The compatibility guide describes an earlier `0.2.0.dev0` shape; compare its field names with the pinned version above when planning a mapping.

## Sources

All source readings below are dated December 7, 2026. Repository links pin the text or schema used here; product documentation states the documented contract as of that date.

<!-- generated:sources start -->

### Specification and schemas

- [ossie/blob/0d83b6d/core-spec/expression_language.md](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/expression_language.md) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/extended_metadata.md](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/extended_metadata.md) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/relational_semantics.md](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/relational_semantics.md) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md#ai-context-structure](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#ai-context-structure) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md#cardinality](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#cardinality) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md#expression-object](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#expression-object) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md#important-notes](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#important-notes) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md#json-representability](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#json-representability) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md#metric-scoping](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#metric-scoping) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md#name-resolution](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#name-resolution) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md#non-portable-extensions](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#non-portable-extensions) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec.md#semantic-model](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec.md#semantic-model) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/spec_layers.md](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/spec_layers.md) — read 2026-12-07.
- [ossie/blob/0d83b6d/core-spec/wide_table_semantics.md](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/core-spec/wide_table_semantics.md) — read 2026-12-07.
- [ossie/blob/0d83b6d/docs/spec_changes.md](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/docs/spec_changes.md) — read 2026-12-07.
- [ossie/blob/0d83b6d/ontology/ontology.md](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/ontology/ontology.md) — read 2026-12-07.
- [ossie/blob/0d83b6d/validation/validate.py](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/validation/validate.py) — read 2026-12-07.
- [ossie/blob/1b1ebb6/core-spec/ossie-schema.json](https://github.com/apache/ossie/blob/1b1ebb620c6a47a85ae126ad21001b7013708ebf/core-spec/ossie-schema.json) — read 2026-12-07.
- [ossie/blob/21e849d/core-spec/ossie-schema.json](https://github.com/apache/ossie/blob/21e849da3bc207c03e79efa2a0f21b325fe3bf86/core-spec/ossie-schema.json) — read 2026-12-07.
- [ossie/blob/22daadc/core-spec/osi-schema.json](https://github.com/apache/ossie/blob/22daadce9f0c6445895f444034345f6991a44ddb/core-spec/osi-schema.json) — read 2026-12-07.
- [ossie/blob/30bce3d/core-spec/spec.md](https://github.com/apache/ossie/blob/30bce3d6ddd40fb7fcc52cf7ca29f390bd7c0be8/core-spec/spec.md) — read 2026-12-07.
- [ossie/blob/3f22030/core-spec/osi-schema.json](https://github.com/apache/ossie/blob/3f220303fd842157e4d2fed31b9380341f001fa5/core-spec/osi-schema.json) — read 2026-12-07.
- [ossie/blob/43b84be/core-spec/ossie-schema.json](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json) — read 2026-12-07.
- [ossie/blob/43b84be/core-spec/ossie-schema.json#L113](https://github.com/apache/ossie/blob/43b84be42c242426cc7fb319607299b476ec0707/core-spec/ossie-schema.json#L113) — read 2026-12-07.
- [ossie/blob/74a7f0a/core-spec/osi-schema.json](https://github.com/apache/ossie/blob/74a7f0aaa773a99f19fc4b138b75c667e8845a1e/core-spec/osi-schema.json) — read 2026-12-07.
- [ossie/blob/c1a3318/core-spec/ossie-schema.json](https://github.com/apache/ossie/blob/c1a33181c815852f059ce7986729612332240ff8/core-spec/ossie-schema.json) — read 2026-12-07.
- [ossie/blob/faf5810/core-spec/osi-schema.json](https://github.com/apache/ossie/blob/faf581054dcf7964d5fe0ceae7d6f415c8ce32a5/core-spec/osi-schema.json) — read 2026-12-07.
- [ossie/blob/osi-0.1.1-rc1/core-spec/osi-schema.json](https://github.com/apache/ossie/blob/osi-0.1.1-rc1/core-spec/osi-schema.json) — read 2026-12-07.

### Governance and project pages

- [ossie-converters](https://github.com/apache/ossie-converters) — read 2026-12-07.
- [ossie/blob/0d83b6d/LICENSE](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/LICENSE) — read 2026-12-07.
- [ossie/blob/0d83b6d/ROADMAP.md](https://github.com/apache/ossie/blob/0d83b6dcdb5e958756524e91cdc99176821d365f/ROADMAP.md) — read 2026-12-07.
- [https://incubator.apache.org/clutch/ossie.html](https://incubator.apache.org/clutch/ossie.html) — read 2026-12-07.
- [https://incubator.apache.org/projects/ossie.html](https://incubator.apache.org/projects/ossie.html) — read 2026-12-07.
- [https://ossie.apache.org/downloads/](https://ossie.apache.org/downloads/) — read 2026-12-07.
- [https://ossie.apache.org/updates/ossie-enters-apache-incubator/](https://ossie.apache.org/updates/ossie-enters-apache-incubator/) — read 2026-12-07.

### Product documentation

- [../features/feature-guides/metrics-and-semantic-models.md](../features/feature-guides/metrics-and-semantic-models.md) — read 2026-12-07.
- [../features/feature-guides/ossie-compatibility.md](../features/feature-guides/ossie-compatibility.md) — read 2026-12-07.
- [https://cloud.google.com/looker/docs/what-is-lookml](https://cloud.google.com/looker/docs/what-is-lookml) — read 2026-12-07.
- [https://docs.cube.dev/docs/data-modeling/concepts/syntax](https://docs.cube.dev/docs/data-modeling/concepts/syntax) — read 2026-12-07.
- [https://docs.cube.dev/docs/integrations/apache-ossie](https://docs.cube.dev/docs/integrations/apache-ossie) — read 2026-12-07.
- [https://docs.cube.dev/docs/introduction](https://docs.cube.dev/docs/introduction) — read 2026-12-07.
- [https://docs.getdbt.com/docs/build/about-metricflow](https://docs.getdbt.com/docs/build/about-metricflow) — read 2026-12-07.
- [https://docs.getdbt.com/docs/build/ossie-semantic-models](https://docs.getdbt.com/docs/build/ossie-semantic-models) — read 2026-12-07.
- [https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_create_semantic_view_from_ossie_yaml) — read 2026-12-07.
- [https://docs.snowflake.com/en/sql-reference/stored-procedures/system_read_ossie_yaml_from_semantic_view](https://docs.snowflake.com/en/sql-reference/stored-procedures/system_read_ossie_yaml_from_semantic_view) — read 2026-12-07.
- [https://docs.snowflake.com/en/user-guide/views-semantic/overview](https://docs.snowflake.com/en/user-guide/views-semantic/overview) — read 2026-12-07.
- [ossie/blob/32c293c/converters/cube/README.md](https://github.com/apache/ossie/blob/32c293c79a80b0c11e01bd76357950284aeaf3f8/converters/cube/README.md) — read 2026-12-07.

<details>
<summary>Commits cited</summary>

- [057d2db](https://github.com/apache/ossie/commit/057d2db662ebc04a413ab72b4be19ebc515d23f9) — 2026-04-20: Add GoodData vendor and MAQL dialect to OSI spec. Read 2026-12-07.
- [08d2ad3](https://github.com/apache/ossie/commit/08d2ad3ad338cf1c3ab4abf5384df2312ef72764) — 2026-11-10: feat(core-spec): nonportable_extensions object data with portability and quoting rules (breaking) (#522). Read 2026-12-07.
- [0d83b6d](https://github.com/apache/ossie/commit/0d83b6dcdb5e958756524e91cdc99176821d365f) — 2026-12-07: fix(validation): warn, not fail, on a dataset qualifier in a vendor field expression (#882). Read 2026-12-07.
- [1b1ebb6](https://github.com/apache/ossie/commit/1b1ebb620c6a47a85ae126ad21001b7013708ebf) — 2026-11-20: feat(core-spec): Let dataset-scoped metrics evaluate source measures with AGG() (#726). Read 2026-12-07.
- [21e849d](https://github.com/apache/ossie/commit/21e849da3bc207c03e79efa2a0f21b325fe3bf86) — 2026-11-03: docs(core-spec): Let dataset-scoped metrics reference source columns as source.column (#633). Read 2026-12-07.
- [2284fcb](https://github.com/apache/ossie/commit/2284fcb0ec5652eecc4e1987bd11c4c1741a3c8e) — 2026-09-14: fix(core-spec): drop root-level dialects and vendors from the schema (#397). Read 2026-12-07.
- [22daadc](https://github.com/apache/ossie/commit/22daadce9f0c6445895f444034345f6991a44ddb) — 2026-02-13: Add required version property (1.0) to JSON Schema. Read 2026-12-07.
- [2af09b2](https://github.com/apache/ossie/commit/2af09b20b8ff5641c3780a9940dc0c94249ae1b3) — 2026-03-09: Version change from 1.0 to 0.1.1. Read 2026-12-07.
- [30bce3d](https://github.com/apache/ossie/commit/30bce3d6ddd40fb7fcc52cf7ca29f390bd7c0be8) — 2025-12-12: First version of the spec. Read 2026-12-07.
- [31400fe](https://github.com/apache/ossie/commit/31400fe842ef71dda161ffb39600fdbb7ca0218c) — 2026-11-30: feat(core-spec): make relationship cardinality explicit (#794). Read 2026-12-07.
- [32c293c](https://github.com/apache/ossie/commit/32c293c79a80b0c11e01bd76357950284aeaf3f8) — 2026-10-13: fix(core-spec): require a column in primary_key and in each unique key (#574). Read 2026-12-07.
- [35a2ea3](https://github.com/apache/ossie/commit/35a2ea37e0d852a4da142344f743e5e6981d0598) — 2026-11-30: feat(core-spec): rename expression.dialects to nonportable_dialects (breaking) (#817). Read 2026-12-07.
- [3f22030](https://github.com/apache/ossie/commit/3f220303fd842157e4d2fed31b9380341f001fa5) — 2026-05-19: Bump version to 0.2.0.dev0 on main. Read 2026-12-07.
- [43b84be](https://github.com/apache/ossie/commit/43b84be42c242426cc7fb319607299b476ec0707) — 2026-12-02: feat(core-spec): add presentation metadata to fields and metrics (extended metadata, part 1) (#287). Read 2026-12-07.
- [5eb0523](https://github.com/apache/ossie/commit/5eb052343d076de998131a14b3a7a5f759e21a7f) — 2026-11-13: docs(core-spec): Let model-scoped metrics evaluate dataset-scoped metrics with AGG() (#703). Read 2026-12-07.
- [6c31730](https://github.com/apache/ossie/commit/6c3173054f2b0556bd7bedbb3f204ee5712f1600) — 2026-07-23: Add datatype field to Field and Metric; reframe is_time as role marker (#113). Read 2026-12-07.
- [6deb2fb](https://github.com/apache/ossie/commit/6deb2fbadd569d2352433d961eb22fa26667d24c) — 2026-11-19: fix(core-spec, ontology): reject a list that names the same thing twice (#705). Read 2026-12-07.
- [7205e15](https://github.com/apache/ossie/commit/7205e15253ae3f340f8f191e978685006f5fa72d) — 2026-10-22: docs(core-spec): Clarify name resolution for fields, keys, relationships, and metrics (#486). Read 2026-12-07.
- [74a7f0a](https://github.com/apache/ossie/commit/74a7f0aaa773a99f19fc4b138b75c667e8845a1e) — 2026-01-30: Add JSON Schema and Python validator. Read 2026-12-07.
- [7e984cb](https://github.com/apache/ossie/commit/7e984cb15815e4c9efc5885aa753163afb83106d) — 2026-05-21: Change vendor_name from enum to free-form string. Read 2026-12-07.
- [938a439](https://github.com/apache/ossie/commit/938a439f0170abfe702952f6871f2221690becb5) — 2026-09-23: fix(validation): reject empty identifiers and survive nested input (#414). Read 2026-12-07.
- [9cfc1e8](https://github.com/apache/ossie/commit/9cfc1e8d1c7f907e734561a27de9cb3264034531) — 2026-06-16: Relicense docs and specification under Apache License 2.0. Read 2026-12-07.
- [a498fce](https://github.com/apache/ossie/commit/a498fce5455dcc209605cdbb30b21e47068ff15e) — 2026-10-25: feat(core-spec): decouple core spec from specific vendors (#617). Read 2026-12-07.
- [be2c73f](https://github.com/apache/ossie/commit/be2c73ff79dfeb39791807947bbf5989e9e00b83) — 2026-09-21: core-spec: define OSSIE_SQL_2026 as a dialect (#439). Read 2026-12-07.
- [c02409c](https://github.com/apache/ossie/commit/c02409cf746e0150ed4134185e3d9ac93fdca143) — 2026-08-26: Rename remaining OSI references to Ossie (#288). Read 2026-12-07.
- [c109cf5](https://github.com/apache/ossie/commit/c109cf5b0a06970a97599e8f7c2a72859822a3a4) — 2026-09-08: [OSSIE][SIGMA] Add bidirectional Sigma Computing data model converter (#297). Read 2026-12-07.
- [c1a3318](https://github.com/apache/ossie/commit/c1a33181c815852f059ce7986729612332240ff8) — 2026-11-09: chore: move the in-development version to 0.3.0.dev0 (#691). Read 2026-12-07.
- [c2233f0](https://github.com/apache/ossie/commit/c2233f0255ba5ba2dbda1afb50e54f8302930a63) — 2026-05-28: chore: remove unused top-level dialects and vendors from osi-schema. Read 2026-12-07.
- [cc919e9](https://github.com/apache/ossie/commit/cc919e9e3818f5e0b798aa081345630d5af57b64) — 2026-09-16: Define one semantic model per document without a wrapper (#383). Read 2026-12-07.
- [fae8f41](https://github.com/apache/ossie/commit/fae8f416babfe9c996591bccf9515ecac482cc7e) — 2026-10-21: feat(core-spec): support dataset-scoped metrics (#591). Read 2026-12-07.
- [faf5810](https://github.com/apache/ossie/commit/faf581054dcf7964d5fe0ceae7d6f415c8ce32a5) — 2026-05-19: Bump version to 0.1.1. Read 2026-12-07.

</details>

<!-- generated:sources end -->
