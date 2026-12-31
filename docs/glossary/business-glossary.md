---
title: Business Glossary
description: "Build a Business Glossary in DataHub to define a shared vocabulary of business terms and link them to physical data assets."
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Business Glossary

<FeatureAvailability/>

## Introduction

When working in complex data ecosystems, it is very useful to organize data assets using a shared vocabulary. The Business Glossary feature in DataHub helps you do this, by providing a framework for defining a standardized set of data concepts and then associating them with the physical assets that exist within your data ecosystem.

Within this document, we'll introduce the core concepts comprising DataHub's Business Glossary feature and show you how to put it to work in your organization.

### Terms & Term Groups

A Business Glossary is comprised of two important primitives: Terms and Term Groups.

- **Terms**: words or phrases with a specific business definition assigned to them.
- **Term Groups**: act like folders, containing Terms and even other Term Groups to allow for a nested structure.

Both Terms and Term Groups allow you to add documentation and unique owners.

For Glossary Terms, you are also able to establish relationships between different Terms in the **Related Terms** tab. Here you can create Inherits, Contains, Synonym, Antonym, Translates to, Valid values and Related to relationships, and filter the tab by relationship type. The term's sidebar also lists its relationships. Finally, you can view all of the entities that have been tagged with a Term in the **Related Entities** tab.

Relationships between Terms are what turn a Business Glossary into a **business ontology** — a connected, machine-readable model of your business that can be visualized, traversed, and queried. See [What is an Ontology?](../features/feature-guides/ontology/overview.md), and [What is RDF?](../standards/rdf.md) for the open formats an ontology is written in.

## Getting to your Glossary

In order to view a Business Glossary, users must have the Platform Privilege called `Manage Glossaries` which can be granted by creating a new Platform [Policy](../authorization/policies.md).

Once granted this privilege, you can access your Glossary by clicking the dropdown at the top of the page called **Govern** and then click **Glossary**:

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/glossary-button.png"/>
</p>

You are now at the root of your Glossary and should see all Terms and Term Groups with no parents assigned to them. You should also notice a hierarchy navigator on the left where you can easily check out the structure of your Glossary!

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/root-glossary.png"/>
</p>

## Creating a Term or Term Group

There are two ways to create Terms and Term Groups through the UI. First, you can create directly from the Glossary home page by clicking the menu dots on the top right and selecting your desired option:

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/root-glossary-create.png"/>
</p>

You can also create Terms or Term Groups directly from a Term Group's page. In order to do that you need to click the menu dots on the top right and select what you want:

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/create-from-node.png"/>
</p>

Note that the modal that pops up will automatically set the current Term Group you are in as the **Parent**. You can easily change this by selecting the input and navigating through your Glossary to find your desired Term Group. In addition, you could start typing the name of a Term Group to see it appear by searching. You can also leave this input blank in order to create a Term or Term Group with no parent.

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/create-modal.png"/>
</p>

## Editing a Term or Term Group

In order to edit a Term or Term Group, you first need to go the page of the Term or Term group you want to edit. Then simply click the edit icon right next to the name to open up an inline editor. Change the text and it will save when you click outside or hit Enter.

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/edit-term.png"/>
</p>

## Moving a Term or Term Group

Once a Term or Term Group has been created, you can always move it to be under a different Term Group parent. In order to do this, click the menu dots on the top right of either entity and select **Move**.

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/move-term-button.png"/>
</p>

This will open a modal where you can navigate through your Glossary to find your desired Term Group.

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/move-term-modal.png"/>
</p>

## Deleting a Term or Term Group

In order to delete a Term or Term Group, you need to go to the entity page of what you want to delete then click the menu dots on the top right. From here you can select **Delete** followed by confirming through a separate modal. **Note**: at the moment we only support deleting Term Groups that do not have any children. Until cascade deleting is supported, you will have to delete all children first, then delete the Term Group.

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/delete-button.png"/>
</p>

## Lifecycle Stages

A Term can have a lifecycle stage that tracks where it is in your review process. DataHub comes with these stages for Terms:

| Stage      | Shown in default search |
| ---------- | ----------------------- |
| Draft      | No                      |
| In Review  | No                      |
| Rejected   | No                      |
| Published  | Yes                     |
| Deprecated | Yes                     |
| Archived   | No                      |

A Term without a stage is active and visible everywhere. To change a Term's stage, go to its entity page, click the menu dots on the top right and select **Change stage**. You need the **Edit Lifecycle Stage** privilege (or **Edit Entity**) on the Term.

Terms in a hidden stage stay out of default search results, but anyone who can manage a Term Group still sees them in that group in the Glossary sidebar. A Term's stage is shown next to its name in the Glossary and in search results, and stage changes appear in the Term's change history.

Each stage can restrict which stages a Term may move from (`allowedPreviousStages`). A change that breaks that rule is refused. Stages are `lifecycleStageType` entities, so you can edit them or add your own, for example with the [Python SDK or OpenAPI](../api/datahub-apis.md).

## Versioning a Term

When entity versioning is enabled (`ENTITY_VERSIONING_ENABLED=true`), a Term can have several versions, for example when a definition changes but the old one must stay available. To create one, go to the latest version of the Term, click the menu dots on the top right and select **New version**. You need the same rights as for editing the Term.

The new version copies the previous version's metadata, such as owners, domain, tags and links, and starts in the **Draft** stage, so the previous version stays the latest one until the new version is published. Once the new version leaves Draft and is the newest visible version, it becomes the latest. If the latest version is later moved into a hidden stage, the newest visible version becomes the latest instead. All versions of a Term are listed in its versions drawer.

## Adding a Term to an Entity

Once you've defined your Glossary, you can begin attaching terms to data assets. To add a Glossary Term to an asset, go to the entity page of your asset and find the **Add Terms** button on the right sidebar.

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/add-term-to-entity.png"/>
</p>

In the modal that pops up you can select the Term you care about in one of two ways:

- Search for the Term by name in the input
- Navigate through the Glossary dropdown that appears after clicking into the input

<p align="center">
  <img width="70%"  src="https://raw.githubusercontent.com/datahub-project/static-assets/main/imgs/glossary/add-term-modal.png"/>
</p>

## Privileges

Glossary Terms and Term Groups abide by metadata policies like other entities. However, there are two special privileges provided for configuring privileges within your Business Glossary.

- **Manage Direct Glossary Children**: If a user has this privilege on a Glossary Term Group, they will be able to create, edit, and delete Terms and Term Groups directly underneath the Term Group they have this privilege on.
- **Manage All Glossary Children**: If a user has this privilege on a Glossary Term Group, they will be able to create, edit, and delete any Term or Term Group anywhere underneath the Term Group they have this privilege on. This applies to the children of a child Term Group as well (and so on).

The platform privilege **Manage Glossaries** allows creating Terms and Term Groups anywhere in the Glossary, including at its root.

In DataHub Cloud, users who cannot create a Term or Term Group can propose one instead:

- **Propose Create Glossary Term** allows proposing a new Term.
- **Propose Create Glossary Node** allows proposing a new Term Group.

Both are platform privileges, and all default roles, Readers included, have them. A custom role or policy needs them for its users to propose.

**Add Term** and **Add Term Group** are enabled for users who can create there, or in DataHub Cloud have the matching Propose Create privilege. Otherwise they are disabled, or hidden on an empty Glossary or Term Group. In the create form, **Create** is enabled when the user can create where the form was opened (the Term Group, or the Glossary root). In DataHub Cloud, **Propose** is enabled when the user has the matching Propose Create privilege. When the user clicks **Create**, the server checks permission against the parent chosen in the form. The **Create Glossary** button on the Glossary page follows the same rule as **Add Term Group** at the Glossary root, and is disabled without it.

Changing a Term's lifecycle stage requires the **Edit Lifecycle Stage** privilege (or **Edit Entity**) on that Term.

## Shift left and bring your glossary into Git

You can use this [Github Action](https://github.com/acryldata/business-glossary-sync-action) and bring your Business Glossary into your git repositories. This can be the starting point to manage glossary in git.

## Managing Glossary with Git

In many cases, it may be preferable to manage the Business Glossary in a version-control system like git. This can make
managing changes across teams easier, by funneling all changes through a change management and review process.

To manage your glossary using Git, you can define it within a file and then use the DataHub CLI to ingest
it into DataHub whenever a change is made (e.g. on a `git commit` hook). For detailed information about the format of
the glossary file, and how to ingest it into DataHub, check out the [Business Glossary](../generated/ingestion/sources/business-glossary.md) source guide.

## About Glossary Term Relationships

DataHub supports 7 different kinds of relationships _between_ individual Glossary Terms: **Inherits From**, **Contains**, **Synonym**, **Antonym**, **Translates to**, **Valid values** and **Related to**.

**Contains** can be used to relate two Glossary Terms when one is a _superset_ of or _consists_ of another.
For example: **Address** Term _Contains_ **Zip Code** Term, **Street** Term, & **City** Term (_Has-A_ style relationship)

**Inherits** can be used to relate two Glossary Terms when one is a _sub-type_ or _sub-category_ of another.
For example: **Email** Term _Inherits From_ **PII** Term (_Is-A_ style relationship)

**Related to** can be used to relate two Glossary Terms that are connected but fit neither of the above.
For example: **Revenue** Term is _Related to_ **Profit** Term. It reads the same from both Terms.

**Synonym** can be used when two Glossary Terms mean the same thing.
For example: **Revenue** Term is a _Synonym_ of **Turnover** Term. It reads the same from both Terms.

**Antonym** can be used when two Glossary Terms mean opposite things.
For example: **Profit** Term is an _Antonym_ of **Loss** Term. It reads the same from both Terms.

**Translates to** can be used when one Glossary Term is another expressed in a different language or dialect.
For example: **Revenue** Term _Translates to_ **Umsatz** Term. From the other side, **Umsatz** is _Translated from_ **Revenue**.

**Valid values** can be used to list the allowed values of an enumerated Term.
For example: **Color** Term has the _Valid values_ **Red**, **Green** and **Blue**. From the other side, **Red** is a _Valid value for_ **Color**.

Each relationship is stored on one of the two Terms and shown on both. On the Term that does not store it, Contains reads as _Contained by_, Inherits as _Inherited by_, Translates to as _Translated from_ and Valid values as _Valid value for_.
When adding a relationship you can pick either direction; the relationship is then stored on the Term that reads it forwards.

These relationship types allow you to map the concepts existing within your organization, enabling you to
change the mapping between concepts behind the scenes, without needing to change the Glossary Terms
that are attached to individual Data Assets and Columns.

For example, you can define a very specific, concrete Glossary Term like `Email Address` to represent a physical
data type, and then associate this with a higher-level `PII` Glossary Term via an `Inheritance` relationship.
This allows you to easily maintain a set of all Data Assets that contain or process `PII`, while keeping it easy to add
and remove new Terms from the `PII` Classification, e.g. without requiring re-annotation of individual Data Assets or Columns.

A relationship can be removed from the **Related Terms** tab or sidebar of either Term, even when it is stored on the other Term. Adding or removing relationships requires permission to manage the Term, and a relationship stored on the other Term also requires permission to edit that Term.

## Demo

Check out [our demo site](https://demo.datahub.com/glossary) to see an example Glossary and how it works!

### GraphQL

- [addTerm](../../graphql/mutations.md#addterm)
- [addTerms](../../graphql/mutations.md#addterms)
- [batchAddTerms](../../graphql/mutations.md#batchaddterms)
- [removeTerm](../../graphql/mutations.md#removeterm)
- [batchRemoveTerms](../../graphql/mutations.md#batchremoveterms)
- [createGlossaryTerm](../../graphql/mutations.md#createglossaryterm)
- [createGlossaryNode](../../graphql/mutations.md#createglossarynode) (Term Group)
- [setLifecycleStage](../../graphql/mutations.md#setlifecyclestage)
- [createGlossaryTermVersion](../../graphql/mutations.md#createglossarytermversion)

You can easily fetch the Glossary Terms for an entity with a given its URN using the **glossaryTerms** property. Check out [Working with Metadata Entities](../api/graphql/how-to-set-up-graphql.md#querying-for-glossary-terms-of-an-asset) for an example.

## Resources

- [Creating a Business Glossary and Putting it to use in DataHub](https://medium.com/datahub-project/creating-a-business-glossary-and-putting-it-to-use-in-datahub-43a088323c12)
- [Tags and Terms: Two Powerful DataHub Features, Used in Two Different Scenarios](https://medium.com/datahub-project/tags-and-terms-two-powerful-datahub-features-used-in-two-different-scenarios-b5b4791e892e)

## Feedback / Questions / Concerns

We want to hear from you! For any inquiries, including Feedback, Questions, or Concerns, reach out on Slack!
