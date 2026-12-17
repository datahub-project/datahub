---
description: "Use DataHub Cloud Change Proposals to crowdsource Tags, Terms, Owners, Domains, Data Products, and other metadata edits with reviewer approval."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Change Proposals

<FeatureAvailability saasOnly />

## Overview

Keeping your data organized can be hard work when you have a limited number of data owners. With DataHub Cloud, you can crowdsource metadata completion using change proposals. Change Proposals enable data users to suggest Tags, Terms, Domains, Owners, Descriptions, and even Structured Properties to be added to data assets, and to propose creation of new Glossary Terms, Glossary Nodes, Domains, and Data Products. Once a change proposal is raised, data owners and stewards can review change proposals, approving or denying these suggestion.

## Permissions

### Creating Proposals

To create proposals on assets, users need to have the following resource privileges:

- `Propose Tags`
- `Propose Glossary Terms`
- `Propose Owners`
- `Propose Domains`
- `Propose Structured Properties`
- `Propose Description`
- `Propose Dataset Column Tags`
- `Propose Dataset Column Glossary Terms`
- `Propose Dataset Column Structured Properties`
- `Propose Dataset Column Descriptions`

To create proposals to change the Business Glossary, Domains, or Data Products, users need to have the following platform privileges:

- `Propose Create Glossary Term`
- `Propose Create Glossary Node`
- `Propose Create Domain`
- `Propose Create Data Product`

Which are granted by default using the **Reader**, **Editor**, and **Admin** roles by default.

### Reviewing Proposals

To review proposals for an asset, users need to have the following resource privileges:

- `Manage Tag Proposals`
- `Manage Glossary Term Proposals`
- `Manage Structured Property Proposals`
- `Manage Domain Proposals`
- `Manage Owner Proposals`
- `Manage Description Proposals`

To review proposals to change the Business Glossary, users need to have the following platform privileges:

- `Manage Glossaries`

To review proposals to create a new Domain, users need:

- `Manage Domains`

To review proposals to create a new Data Product, users need one of:

- `Manage Data Products` on the Domain of the proposed Data Product, when it has one
- `Manage All Data Products`, which covers Data Products in any Domain and is the only way to review a proposed Data Product without a Domain

Which are granted by default **Editor** and **Admin** roles.

## Using Approval Workflows

### Proposing Tags and Glossary Terms

1. When adding a Tag or Glossary Term to a column or entity, you will see a propose button.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/propose_term_on_dataset.png"/>
</p>

2. After proposing the Glossary Term, you will see it appear in a proposed state.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/proposed_term_on_dataset.png"/>
</p>

3. This proposal will be sent to the inbox of reviewers.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/proposed_term_to_dataset_in_inbox.png"/>
</p>

4. From there, they can choose to either accept or reject the proposal. A full log of all accepted or rejected proposals is kept for each user.

### Proposing Owners

1. When adding an Owner to an entity, you will see a propose button.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/propose_owner_on_dataset.png"/>
</p>

2. After proposing the Owner(s), you will see the owner(s) appear in a proposed state.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/proposed_owner_on_dataset.png"/>
</p>

3. This proposal will be sent to the inbox of reviewers.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/proposed_owner_to_dataset_in_inbox.png"/>
</p>

4. From there, they can choose to either accept or reject the proposal. A full log of all accepted or rejected proposals is kept for each user.

### Proposing Domain

1. When adding a Domain to an entity, you will see a propose button.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/propose_domain_on_dataset.png"/>
</p>

2. After proposing the Domain, you will see the Domain appear in a proposed state.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/proposed_domain_on_dataset.png"/>
</p>

3. This proposal will be sent to the inbox of reviewers.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/proposed_domain_to_dataset_in_inbox.png"/>
</p>

4. From there, they can choose to either accept or reject the proposal. A full log of all accepted or rejected proposals is kept for each user.

### Proposing Structured Properties

1. When adding a Structured property to a column or an entity, you will see a propose button.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/propose_property_on_dataset.png"/>
</p>

2. After proposing the Structured Properties, you will see them appear in a proposed state.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/proposed_property_on_dataset.png"/>
</p>

3. This proposal will be sent to the inbox of reviewers.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/proposed_property_to_dataset_in_inbox.png"/>
</p>

4. From there, they can choose to either accept or reject the proposal. A full log of all accepted or rejected proposals is kept for each user.

### Proposing Documentation or Description Updates

1. When updating the documentation of any entity, or description of a dataset column, you can click the propose button

2. This proposal will be sent to the inbox of reviewers.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/inbox_with_description_proposal.png"/>
</p>

3. From there, they can choose to either accept or reject the proposal.

### Proposing additions to your Business Glossary

1. Navigate to your glossary by going to the Govern menu in the top right and selecting Glossary.

2. Click the plus button to create a new Glossary Term. From that menu, select Propose.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/proposing_new_glossary_term.png"/>
</p>

3. This proposal will be sent to the inbox of reviewers.

<p align="left">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/proposals/inbox_with_new_glossary_proposal.png"/>
</p>

4. From there, they can choose to either accept or reject the proposal. A full log of all accepted or rejected proposals is kept for each user.

### Proposing a new Domain

1. Navigate to **Govern > Domains**. The plus button on the Domains page and in the Domains sidebar is available if you have `Create Domains` or `Propose Create Domain`. Users who can only propose see a **Propose new Domain** tooltip on that button.
2. Click plus to open **Create New Domain**. To nest the Domain, pick a parent Domain (or open plus from an existing parent Domain).
3. Fill in the Domain name (required). Optionally add a description and a custom id.
4. Click **Propose**. **Save** creates the Domain immediately and requires `Create Domains`. **Propose** requires `Propose Create Domain`. You can add an optional note for reviewers.
5. The proposal appears in the **Task Center** for users with `Manage Domains`. Before accepting, reviewers can edit the proposed name, description, and parent Domain. Accepting creates the Domain (nested under the parent Domain when one was set). Rejecting leaves no Domain behind.

### Proposing a new Data Product

You can propose a Data Product from a Domain or from the **Data Products** page. A Data Product does not need a Domain.

**From a Domain:**

1. Open the Domain that should own the Data Product and go to the **Data Products** tab.
2. Click plus to open the create Data Product modal. The Data Product's Domain is the Domain you launched from.
3. Fill in the Data Product name (required) and optionally a description.
4. Click **Propose**. **Create** writes the Data Product immediately and requires `Manage Data Products` on that Domain or `Manage All Data Products`. **Propose** requires `Propose Create Data Product`. You can add an optional note for reviewers.

**From the Data Products page:**

1. Go to the **Data Products** page and open the create Data Product modal.
2. Fill in the Data Product name (required), and optionally a description and a Domain.
3. Click **Propose**. **Create** writes the Data Product immediately and requires `Manage All Data Products`. **Propose** requires `Propose Create Data Product`. You can add an optional note for reviewers.

The proposal appears in the **Task Center** for users who can review it: `Manage Data Products` on its Domain or `Manage All Data Products`, or only `Manage All Data Products` when it has no Domain. Before accepting, reviewers can edit the proposed name, description, Domain, and parent Data Product. Accepting creates the Data Product, in its Domain if it has one. Rejecting leaves no Data Product behind.

### Reviewing Proposals

Proposals will be visible inside your **Task Center**, which is accessible via the navigation sidebar. From the task center, you can choose to accept or deny proposals sourced for assets you are responsible for.

### Requiring a Note on Review Decisions

This feature is not enabled by default; contact your DataHub representative to enable it.

Admins can require reviewers to explain their decision with a note. Go to **Settings > Manage > Proposals** and, for each proposal type, choose whether a note is required to **Approve**, to **Reject**, or both, then click **Save**. Types are grouped into **Asset metadata** (tags, glossary terms, description, owners, domain, structured properties, lifecycle stage, data contract), **New entities** (glossary term, term group, domain, data product), **Context** (documents, evals, observation clusters) and **Workflows** (workflow requests). Types whose feature is not enabled are not listed, and no note is required for them. A group checkbox turns the requirement on or off for the whole group. The page is shown to users with the `Manage Platform Settings` privilege. No note is required until an admin turns it on.

When a note is required, reviewers must enter one before they can approve or reject, for single and bulk decisions, in the Task Center, on an asset, and on the review pages for documents, evals and observation clusters. For workflow requests, the review comment is the note.

The requirement also applies to the `acceptProposals`, `rejectProposals` and `reviewActionWorkflowFormRequest` GraphQL mutations: a call without a required note fails, so automated pipelines and AI agents must pass one. The note is stored with the decision and returned by the API, so the proposer and downstream automation can read the reason.

## Change Proposal Notifications

You can enable notifications in the following scenarios:

- A proposal you raised is approved or denied
- You are assigned to a new change proposal
- A proposal you are assigned to is approved or denied

Via **Slack**, **Microsoft Teams** and **Email**.

To enable notifications, navigate to **Settings > My Notifications**.

### Daily Proposal Digest

:::caution Public Beta
The daily proposal digest is in Public Beta. Features, UI, and configuration options are subject to change.
:::

Admins can choose how often people are notified about proposals assigned to them. In **Settings > Notifications**, the **Proposal notifications** setting offers two options:

- **Immediate** (default): each assigned person is notified about each proposal as it is raised, and again when it is approved or denied.
- **Daily**: each assigned person gets at most one digest a day instead of a notification per proposal.

The setting is shown to users with the `Manage Global Settings` privilege. It is stored in the global settings as `defaultProposalNotificationCadence` (`IMMEDIATE` or `DAILY`; unset means `IMMEDIATE`).

With **Daily** selected:

- Users assigned to a proposal, either directly or through a role, no longer get the per-proposal "new proposal" and "proposal approved or denied" notifications for proposals they did not raise or decide, on any of their channels (email, Slack, Microsoft Teams). The digest delivers them instead, on the channels where they have those notifications turned on.
- The digest runs once a day, at 02:00 UTC by default, and covers the 24 hours before the hour it starts in. It lists the proposals raised in the window as **New**, the ones approved or denied in it as **Decided**, and the person's other open proposals as **Also pending**. A digest only lists proposals the person can view, by the same rule as the proposals inbox. **New** and **Also pending** go to the channels where the person has "new proposal" notifications on, and **Decided** to the channels where they have "proposal approved or denied" notifications on. A person gets a digest only when, after these checks, a proposal assigned to them was raised or decided in the window; a channel that would get nothing new or decided gets no digest.
- Proposals a person raised themselves are not listed as new or pending for them, and neither are decisions they made or decisions on their own proposals.
- These notifications are still sent right away: the update to the person who raised a proposal when it is approved or denied, the new proposal and proposal approved or denied notifications to an assigned person who raised the proposal, the proposal approved or denied notification to an assigned person who made the decision, notifications to an assigned group's own channel, and the organization-wide proposal notifications channel. Members of an assigned group do not get a personal digest.
- In **Settings > My Notifications**, the affected notification types show the note "Your organization sends these as a daily digest."
- The digest covers tag, glossary term, owner, domain, structured property, description and lifecycle stage proposals, and proposals to create glossary terms and term groups.

The digest does not catch up on missed notifications. Notifications skipped while the setting was **Daily** are not sent after switching back to **Immediate**, and a digest that fails to send, or a day the digest does not run, is not retried later.

:::note
The **Proposal notifications** setting is available on DataHub Cloud v2.5.0 and later. On-prem, it needs a v2.5.0 image. It is on by default from `acryl-datahub` Helm chart 2.0.180, and admins can turn it off with the Helm value `global.datahub.notifications.proposalCadence.enabled: false`. On charts 2.0.165 to 2.0.179 it is off unless that value is set to `true`. Where the setting is not available, every proposal notification is sent immediately.
:::

## Creating Proposals via API

DataHub exposes a GraphQL API for each type of change proposal. At a high level, callers of this API will be required to provide the following details:

1. A unique identifier for the target Metadata Entity (URN)
2. An optional sub-resource identifier which designates a sub-resource to attach the Tag, Glossary Term, owner, domain or Structured property to. For example reference to a particular "field" within a Dataset.
3. A unique identifier for the Tag/Glossary Term/Owner/Domain/Structured property they wish to propose (URN)

In the following sections, we will describe how to construct each of these items and use the DataHub GraphQL API to submit Tag or Glossary Term proposals.

#### Constructing an Entity Identifier

Inside DataHub, each Metadata Entity is uniquely identified by a Universal Resource Name, or an URN. This identifier can be copied from the entity page, extracted from the API, or read from a downloaded search result. You can also use the helper methods in the datahub python library given a set of components.

#### Constructing a Sub-Resource Identifier

Specific Metadata Entity types have additional sub-resources to which Tags may be applied.
Today, this only applies for Dataset Metadata Entities, which have a "fields" sub-resource. In this case, the `subResource` value would be the field path for the schema field.

#### Finding an Identifier for Tag/Glossary Term/Owner/Domain/Structure property

All of these are uniquely identified by an URN.

Tag URNs have the following format:
`urn:li:tag:<id>`

Glossary Term URNs have the following format:
`urn:li:glossaryTerm:<id>`

Domain URNs have the following format:
`urn:li:domain:<id>`

Owner URNs have the following format:
`urn:li:corpuser:<id>` or `urn:li:corpGroup:<id>`

Structured Property URNs have the following format:
`urn:li:structuredProperty:<id>`

These identifiers can be copied from the url of the corresponding entity pages.

#### Issuing a GraphQL Query

Once we've constructed an Entity URN, any relevant sub-resource identifiers, we're ready to propose! To do so, we'll use the DataHub GraphQL API.

In particular, we'll be using the proposeTags, proposeTerms, proposeDomain, proposeOwners, proposeStructuredProperties, proposeCreateGlossaryTerm, proposeCreateGlossaryNode, proposeCreateDomain, proposeCreateDataProduct, proposeDataContract, and proposeUpdateDescription Mutations, which have the following interface:

```
type Mutation {
  proposeTags(input: ProposeTagsInput!): String! # Returns Proposal URN.
}

input ProposeTagsInput {
  description: String # Optional note explaining the proposal
  resourceUrn: String! # Required. e.g. "urn:li:dataset:(...)"
  subResource: String # Optional. e.g. "fieldName"
  subResourceType: String # Optional. "DATASET_FIELD" for dataset fields
  tagUrns: [String!]! # Required. e.g. ["urn:li:tag:Marketing"]
}
```

```
type Mutation {
  proposeTerms(input: ProposeTermsInput!): String! # Returns Proposal URN.
}

input ProposeTermsInput {
  description: String # Optional note explaining the proposal
  resourceUrn: String! # Required. e.g. "urn:li:dataset:(...)"
  subResource: String # Optional. e.g. "fieldName"
  subResourceType: String # Optional. "DATASET_FIELD" for dataset fields
  termUrns: [String!]! # Required. e.g. ["urn:li:glossaryTerm:Marketing"]
}
```

```
type Mutation {
  proposeDomain(input: ProposeDomainInput!): String! # Returns Proposal URN.
}

input ProposeDomainInput {
  description: String # Optional note explaining the proposal
  resourceUrn: String! # Required. e.g. "urn:li:dataset:(...)"
  domainUrn: String! # Required. e.g. ["urn:li:domain:Marketing"]
}
```

```
type Mutation {
  proposeOwners(input: ProposeOwnersInput!): String! # Returns Proposal URN.
}

input ProposeOwnersInput {
  description: String # Optional note explaining the proposal
  resourceUrn: String! # Required. e.g. "urn:li:dataset:(...)"
  owners: [OwnerInput!]! # Required
}

input OwnerInput {
  ownerUrn: String! # Required. e.g. "urn:li:owner:(...)"
  ownerEntityType: OwnerEntityType! # Required. e.g. "CORP_USER"
  type: OwnershipType # Optional
  ownershipTypeUrn: String # Optional. The urn of the ownership type entity.
}
```

```
type Mutation {
  proposeStructuredProperties(input: ProposeStructuredPropertiesInput!): String! # Returns Proposal URN.
}

input ProposeStructuredPropertiesInput {
  description: String # Optional note explaining the proposal
  resourceUrn: String! # Required. e.g. "urn:li:dataset:(...)"
  subResource: String # Optional. e.g. "fieldName"
  subResourceType: String # Optional. "DATASET_FIELD" for dataset fields
  structuredProperties: [StructuredPropertyInputParams!]!
}

input StructuredPropertyInputParams {
  structuredPropertyUrn: String! # Required. e.g. "urn:li:structuredProperty:(...)"
  values: [PropertyValueInput!]! # Required. e.g. "{ stringValue: ''}"
}
```

```
type Mutation {
  proposeCreateGlossaryTerm(input: CreateGlossaryEntityInput!): Boolean
}

input CreateGlossaryEntityInput {
  id: String # Optional. Otherwise uuid is generated
  name: String! # Required. e.g. "Marketing"
  description: String # Optional
  parentNode: String # Optional. e.g. "urn:li:glossaryNode:(...)"
  proposalNote: String # Optional. Context for the proposal
}
```

```
type Mutation {
  proposeCreateGlossaryNode(input: CreateGlossaryEntityInput!): Boolean
}

input CreateGlossaryEntityInput {
  id: String # Optional. Otherwise uuid is generated
  name: String! # Required. e.g. "Marketing"
  description: String # Optional
  parentNode: String # Optional. e.g. "urn:li:glossaryNode:(...)"
  proposalNote: String # Optional. Context for the proposal
}
```

```
type Mutation {
  proposeCreateDomain(input: CreateDomainProposalInput!): Boolean
}

input CreateDomainProposalInput {
  name: String! # Required. e.g. "Marketing"
  description: String # Optional
  parentDomain: String # Optional. e.g. "urn:li:domain:(...)"
  id: String # Optional. Otherwise uuid is generated when the steward accepts
  proposalNote: String # Optional. Context for the proposal
}
```

```
type Mutation {
  proposeCreateDataProduct(input: CreateDataProductProposalInput!): Boolean
}

input CreateDataProductProposalInput {
  name: String! # Required. e.g. "Customer 360"
  domain: String # Optional. Domain URN, e.g. "urn:li:domain:(...)". Omit to propose a Data Product without a Domain
  description: String # Optional
  proposalNote: String # Optional. Context for the proposal
  parentDataProduct: String # Optional. URN of an existing Data Product to nest the proposed one under
}
```

```
mutation proposeUpdateDescription($input: DescriptionUpdateInput!) {
  proposeUpdateDescription(input: $input)
}

"""
Currently supports DatasetField descriptions only
"""
input DescriptionUpdateInput {
  description: String! # the new description
  resourceUrn: String!
  subResourceType: SubResourceType
  subResource: String
  proposalNote: String # Context for the proposal
}

```

## FAQ

**1. My colleagues have created some proposals, but I'm not seeing this in my Task Center. Why not?**

Most likely, this means your privileges are not configured properly. If you are a DataHub Admin, navigate to **Settings > Permissions** to edit your roles and policies to ensure you have the privileges listed in the **Permissions** section above.
