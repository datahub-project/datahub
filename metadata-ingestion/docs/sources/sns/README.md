## Overview

[Amazon SNS](https://aws.amazon.com/sns/) is AWS's managed pub/sub service. Publishers send messages to a topic and SNS delivers a copy to each subscriber: SQS queues, Lambda functions, Firehose streams, HTTP endpoints, email or SMS.

The `sns` source plugin catalogs the topics of one AWS region as datasets, grouped in a region container, with topic settings and subscription counts as properties, AWS resource tags as DataHub tags, lineage from each topic to its subscribed SQS queues and subscription dead-letter queues, optional tags or glossary terms from message data protection policies, and stateful deletion. Its companion, the [`sqs` source](sqs.md), catalogs the queues; both build URNs the same way so their lineage joins.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| AWS account | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | `platform_instance` defaults to the account id; other accounts' resources use `account_platform_instance_map` or their account id |
| AWS region | [Container](../../metamodel/entities/container.md) (subtype: `Region`) | One per platform (`sns`, and `lambda`, `eventbridge`, `eventbridge-pipes` when those flows are emitted) |
| Topic | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Topic`) | Platform `sns`; name `<region>.<topic name>` |
| SQS queue subscribed to a topic | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | Platform `sqs`; this source only writes lineage onto it, its subtype `Queue` is set by the `sqs` source |
| SQS subscription, subscription redrive policy | Lineage (`upstreamLineage` patch on the queue) | Topic to queue, and topic to subscription dead-letter queue; the dead-letter edge requires `include_subscription_attributes` (default `false`) |
| Lambda function wired to a topic | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Lambda Function`) and [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Lambda Invocation`) | Platform `lambda`; one `invoke` job per function. Requires `lineage.lambda_functions` (default `true`); async destinations opt-in via `lineage.lambda_async_destinations` (default `false`) |
| EventBridge rule targeting a topic | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `EventBridge Rule`) and [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Route`) | Platform `eventbridge`; one `route` job per rule. Requires `lineage.eventbridge_rules` (default `true`) |
| EventBridge event bus | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Event Bus`) | Platform `eventbridge`; input of a non-scheduled rule's job. Requires `lineage.eventbridge_rules` (default `true`) |
| EventBridge Pipe with a topic as target | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `EventBridge Pipe`) and [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Pipe`) | Platform `eventbridge-pipes`; one `pipe` job per pipe. Requires `lineage.eventbridge_pipes` (default `true`) |
| Resource tag | [Tag](../../metamodel/entities/tag.md) (subtype: —) | `Key:Value`, or `Key` for an empty value, added as a patch. Requires `extract_tags` (default `true`) |
| Data protection identifier | [Tag](../../metamodel/entities/tag.md) (subtype: —) or [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | Tag `<tag_prefix>:<identifier>`; a term only for identifiers in `glossary_term_map`, none are created. Opt-in via `data_protection.enabled` (default `false`) |
| Domain pattern match | [Domain](../../metamodel/entities/domain.md) (subtype: —) | Assigned to matching topics via `domain` (default empty); the domain is not created |
| Glue Schema Registry schema | `schemaMetadata` aspect | Opt-in via `glue_schema_registry.enabled` (default `false`) |
| S3 bucket event notification | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | S3 datasets already in DataHub under the notification's bucket and prefix, added as upstreams of the topic; referenced only, subtype set by the S3 source. Opt-in via `lineage.s3_notifications` (default `false`) |
| CloudTrail Lake producer (`Publish` caller) | `observed_producers` custom property, or a Lambda Data Job output edge | IAM roles go into the property; a Lambda function's execution role becomes lineage from its job. Opt-in via `cloudtrail_producers.enabled` (default `false`) |
| Fields shared by a topic and a raw-delivery queue, or mapped by a queue-sourced pipe's input template | Column-level lineage (`fineGrainedLineages`) | Needs schemas on both sides; the subscription case also needs `include_subscription_attributes` (default `false`). Requires `include_column_lineage` (defaults to `glue_schema_registry.enabled`) |
