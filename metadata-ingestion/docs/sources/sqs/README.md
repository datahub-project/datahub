## Overview

[Amazon SQS](https://aws.amazon.com/sqs/) is AWS's managed message queue service. Producers send messages to a queue, consumers poll it, and messages that keep failing move to a dead-letter queue.

The `sqs` source plugin catalogs the queues of one AWS region as datasets, grouped in a region container, with queue settings as properties, AWS resource tags as DataHub tags, lineage from each queue to its dead-letter queue, and stateful deletion. Its companion, the [`sns` source](sns.md), catalogs SNS topics and adds topic-to-queue lineage; both build URNs the same way so their lineage joins.

## Concept Mapping

| Source Concept | DataHub Concept | Notes |
| --- | --- | --- |
| AWS account | [Data Platform Instance](../../metamodel/entities/dataPlatformInstance.md) (subtype: —) | `platform_instance` defaults to the account id; other accounts' resources use `account_platform_instance_map` or their account id |
| AWS region | [Container](../../metamodel/entities/container.md) (subtype: `Region`) | One per platform (`sqs`, and `lambda`, `eventbridge`, `eventbridge-pipes` when those flows are emitted) |
| Queue | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Queue`) | Platform `sqs`; name `<region>.<queue name>` |
| Redrive policy | Lineage (`upstreamLineage` patch) | Queue to its dead-letter queue |
| Lambda function wired to a queue | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `Lambda Function`) and [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Lambda Invocation`) | Platform `lambda`; one `invoke` job per function. Requires `lineage.lambda_functions` (default `true`); async destinations opt-in via `lineage.lambda_async_destinations` (default `false`) |
| EventBridge rule targeting a queue | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `EventBridge Rule`) and [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Route`) | Platform `eventbridge`; one `route` job per rule. Requires `lineage.eventbridge_rules` (default `true`) |
| EventBridge event bus | [Dataset](../../metamodel/entities/dataset.md) (subtype: `Event Bus`) | Platform `eventbridge`; input of a non-scheduled rule's job. Requires `lineage.eventbridge_rules` (default `true`) |
| EventBridge Pipe with a queue as source or target | [Data Flow](../../metamodel/entities/dataFlow.md) (subtype: `EventBridge Pipe`) and [Data Job](../../metamodel/entities/dataJob.md) (subtype: `Pipe`) | Platform `eventbridge-pipes`; one `pipe` job per pipe. Requires `lineage.eventbridge_pipes` (default `true`) |
| Resource tag | [Tag](../../metamodel/entities/tag.md) (subtype: —) | `Key:Value`, or `Key` for an empty value, added as a patch. Requires `extract_tags` (default `true`) |
| Domain pattern match | [Domain](../../metamodel/entities/domain.md) (subtype: —) | Assigned to matching queues via `domain` (default empty); the domain is not created |
| Glue Schema Registry schema | `schemaMetadata` aspect | Opt-in via `glue_schema_registry.enabled` (default `false`) |
| S3 bucket event notification | [Dataset](../../metamodel/entities/dataset.md) (subtype: —) | S3 datasets already in DataHub under the notification's bucket and prefix, added as upstreams of the queue; referenced only, subtype set by the S3 source. Opt-in via `lineage.s3_notifications` (default `false`) |
| CloudTrail Lake producer (`SendMessage` caller) | `observed_producers` custom property, or a Lambda Data Job output edge | IAM roles go into the property; a Lambda function's execution role becomes lineage from its job. Opt-in via `cloudtrail_producers.enabled` (default `false`) |
| Fields shared by a queue and its dead-letter queue, or mapped by a queue-sourced pipe's input template | Column-level lineage (`fineGrainedLineages`) | Needs schemas on both sides. Requires `include_column_lineage` (defaults to `glue_schema_registry.enabled`) |
