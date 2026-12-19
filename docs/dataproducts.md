
# Data Products

**🤝 Version compatibility**

> DataHub Core: **0.10.3** | DataHub Cloud: **0.2.8**<br />
> Data Product Marketplace and Hierarchy requires DataHub Cloud **2.2.0**

## What are Data Products?

Data Products are an innovative way to organize and manage your Data Assets, such as Tables, Topics, Views, Pipelines, Charts, Dashboards, etc., within DataHub. A Data Product can belong to a Domain, and can be easily discovered from Govern > Data Products, or from its Domain when it has one, by various teams or stakeholders within your organization.

## Why Data Products?

A key concept in data mesh architecture, Data Products are independent units of data managed by a specific domain team. They are responsible for defining, publishing, and maintaining their data assets while ensuring high-quality data that meets the needs of its consumers.

## Benefits of Data Products

Data Products help in curating a coherent set of logical entities, simplifying data discovery and governance. By grouping related Data Assets into a Data Product, it allows stakeholders to discover and understand available data easily, supporting data governance efforts by managing and controlling access to Data Products.

## How Can You Use Data Products?

Data Products can be easily published to the DataHub catalog, allowing other teams to discover and consume them. By doing this, data teams can streamline the process of sharing data, making data-driven decisions faster and more efficient.

## Data Products Setup, Prerequisites, and Permissions

Data Product operations use **two different privileges** depending on whether you are acting from the **asset** or from the **Data Product** itself.

| What you're doing                                       | Where in the UI / API                                                                      | Required privilege              | Policy resource                                  |
| ------------------------------------------------------- | ------------------------------------------------------------------------------------------ | ------------------------------- | ------------------------------------------------ |
| Create from the Data Products page                      | Data Products page → Create (sidebar "+", header button, empty state)                      | **Manage All Data Products**    | The platform                                     |
| Propose a new Data Product (DataHub Cloud)              | Create form → Propose; `proposeCreateDataProduct`                                          | **Propose Create Data Product** | The platform                                     |
| Browse from Data Product sidebar, open product profiles | Govern → Data Product; `dataproduct`                                                       | **View Entity** (default)       | Data Products the actor can see                  |
| Move / nest / detach a product                          | Profile menu → Move; `moveDataProduct`                                                     | **Manage Data Products**        | The data product's own Domain (not the parent's) |
| Add or remove assets from a Data Product page           | Data Product → Add Assets; `batchSetDataProduct`                                           | **Manage Data Products**        | **At least one** Domain on the product           |
| Link or unlink a Data Product from an asset profile     | Asset sidebar → Set Data Product; `batchAddToDataProducts` / `batchRemoveFromDataProducts` | **Edit Data Product**           | The **asset** being updated                      |
| Create, update, or delete a Data Product from Domain    | Domain → Data Products tab; `createDataProduct`, `updateDataProduct`, `deleteDataProduct`  | **Manage Data Products**        | Each **Domain** associated with the product      |

Grant these via [Metadata Policies](./authorization/policies.md).

:::note Domain-scoped manage privilege

**Manage Data Products** is a **Domain** privilege, not a Data Product entity privilege. To change membership from the product side, the actor must hold **Manage Data Products** on at least one Domain associated with the Data Product. The product and assets do **not** need to share a Domain — product-side manage access is evaluated independently from asset-side **Edit Data Product** checks. **Manage All Data Products** is a platform privilege that allows these operations in any Domain, and is required to create a Data Product with no Domain. The create buttons on the Data Products page are enabled only with **Manage All Data Products**; without it they are disabled, with a tooltip pointing to a Domain's Data Products tab. In DataHub Cloud, users with **Propose Create Data Product** can still open the form and propose, but its **Create** button stays disabled. The `createDataProduct` API itself also accepts **Manage Data Products** on the chosen Domain when a Domain is given, and only **Manage All Data Products** when no Domain is given. If the product has no Domain associations, product-side manage operations are denied (fail-closed) unless the actor holds **Manage All Data Products**, **Edit Entity** on the product, or **Manage Domains**; asset-side authorization may still allow the change when the actor has **Edit Data Product** on every changed asset. Since the Domain of a Data Product is optional, **Manage All Data Products** also allows setting, changing and removing it; otherwise this requires **Edit Domain** or **Edit Entity** on the product.

A Data Product belongs to at most one Domain; the Domain is optional when creating a product. Authorization still evaluates the full set of unique Domains on the product's `domains` aspect (preferring `domainAssociations`, falling back to the legacy `domains` array) so misconfigured metadata cannot bypass checks.

Renaming a Data Product via `updateName` additionally allows **Edit Entity** on the Data Product URN itself as an alternative to domain-level manage access.
:::

**Edit Data Product** on an asset controls whether someone can change which Data Product(s) that asset belongs to (including add and remove via `batchAddToDataProducts`, `batchRemoveFromDataProducts`, and unsetting via `batchSetDataProduct`). It does **not** authorize rewriting a Data Product's membership list from the product page — that requires **Manage Data Products** on at least one of the product's Domains.

Direct metadata writes (MCP, ingestion) allow membership changes when **either** product-side manage **or** asset-side edit authorization succeeds.

#### What users see without a privilege

The UI disables an action the user is not allowed to take. Two are hidden instead: the product's name in the header is not editable, and the empty Assets module does not show its add-assets link.

| Action                                            | Enabled when the user has                                                                                                                           |
| ------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| Create buttons on the Data Products page          | **Manage All Data Products**; in DataHub Cloud, also **Propose Create Data Product**, to open the form and propose                                  |
| **+ New Data Product** on a Domain's tab          | **Manage Data Products** or **Edit Entity** on that Domain, or **Manage All Data Products**; in DataHub Cloud, also **Propose Create Data Product** |
| **Create** in the Data Products page's form       | **Manage All Data Products**, even when a Domain is chosen                                                                                          |
| **Create** in a Domain tab's form                 | **Manage Data Products** or **Edit Entity** on that Domain, or **Manage All Data Products**                                                         |
| **Propose** in the create form (DataHub Cloud)    | **Propose Create Data Product**                                                                                                                     |
| Edit, Move, and renaming a Data Product           | Manage access to the product (see the note above)                                                                                                   |
| Delete a Data Product                             | Manage access to the product, or **Delete** on the product, and the product has no children                                                         |
| **Add Assets** and the empty Assets module's link | Manage access to the product                                                                                                                        |

Default roles: Admins and Editors have **Manage All Data Products**. In DataHub Cloud, all three default roles, Readers included, have **Propose Create Data Product**. See [Roles](./authorization/roles.md).

:::caution Known issue: domain drift

Membership authorization runs only when `dataProductProperties.assets` changes. Re-domaining a Data Product or asset (**Edit Domains**) does not re-check or remove existing membership. Assets can remain linked after the product or asset moves to a different domain.

:::

## Using Data Products

Data Products can be created using the UI or via a YAML file that is managed using software engineering (GitOps) practices.

### Creating a Data Product (UI)

#### Option 1 Create a Data Product from Govern > Data Product > Create Data Product.

<p align="center">
  <img width="70%" alt="Create Data Product button on the Data Product home page" src="https://raw.githubusercontent.com/datahub-project/static-assets/3ca67aad505de1157a5c5a14ef527dd2d88a1cd1/imgs/data_products/dataproducts-marketplace-create.png"/>
</p>

1. Open **Govern → Data Product**
2. Click **Create Data Product**
3. Choose the **Domain** the product belongs to (optional)
4. Provide a **Name** for the data product (required)
5. Optionally provide a **Description** (recommended)
6. Optionally choose a **Parent Data Product**
7. Click Create

The new product appears as a root (or under the parent you chose) in the Data Product sidebar. You may need to refresh for the new Data Product to appear.

#### Option 2 Navigate to the Domain that will contain this Data Product

<p align="center">
  <img width="70%" alt="Data Products tab on a Domain page" src="https://raw.githubusercontent.com/datahub-project/static-assets/3ca67aad505de1157a5c5a14ef527dd2d88a1cd1/imgs/data_products/dataproducts-tab.png"/>
</p>

Then navigate to the Data Products tab on the Domain's home page, and click '+ New Data Product'.
This will open a new modal where you can configure the settings for your data product. Inside the form, you can choose a name for your Data Product. Most often, this will align with the logical purpose of the Data Product, for example
'Customer Orders' or 'Revenue Attribution'. You can also add documentation for your product to help other users easily discover it. Don't worry, this can be changed later.

<p align="center">
  <img width="70%" alt="Create Data Product modal with name and documentation fields" src="https://raw.githubusercontent.com/datahub-project/static-assets/3ca67aad505de1157a5c5a14ef527dd2d88a1cd1/imgs/data_products/dataproducts-create.png"/>
</p>

Once you've chosen a name and a description, click 'Create' to create the new Data Product. Once you've created the Data Product, you can click on it to continue on to the next step, adding assets to it.

### Assigning an Asset to a Data Product (UI)

You can assign an asset to a Data Product either using the Data Product page as the starting point or the Asset's page as the starting point.
On a Data Product page, click the 'Add Assets' button on the top right corner to add assets to the Data Product.

<p align="center">
  <img width="70%" alt="Add Assets button on a Data Product page" src="https://raw.githubusercontent.com/datahub-project/static-assets/3ca67aad505de1157a5c5a14ef527dd2d88a1cd1/imgs/data_products/dataproducts-add-assets.png"/>
</p>

On an Asset's profile page, use the right sidebar to locate the Data Product section. Click 'Set Data Product', and then search for the Data Product you'd like to add this asset to. When you're done, click 'Add'.

<p align="center">
  <img width="70%" alt="Set Data Product control in an asset's right sidebar" src="https://raw.githubusercontent.com/datahub-project/static-assets/3ca67aad505de1157a5c5a14ef527dd2d88a1cd1/imgs/data_products/dataproducts-set.png"/>
</p>

To remove an asset from a Data Product, click the 'x' icon on the Data Product label on either the asset profile or the Data Product page (each path uses the privilege listed in the table above).

#### Multiple Data Products per Asset

**By default**, assets can be associated with multiple Data Products simultaneously. This provides flexibility for different organizational perspectives - for example, a dataset might be part of both a domain-specific product and a cross-functional analytics product.

With this default behavior:

- Assets can belong to multiple Data Products at once
- The UI allows you to add an asset to multiple Data Products without removing it from existing ones
- You can view all Data Products an asset belongs to from the asset's profile page

If you prefer the behavior where an asset can only belong to a single Data Product at a time (automatically removing it from other Data Products when assigned to a new one), you can disable this feature by setting the `MULTIPLE_DATA_PRODUCTS_PER_ASSET` environment variable to `false`:

```bash
MULTIPLE_DATA_PRODUCTS_PER_ASSET=false
```

See the [Environment Variables](deploy/environment-vars.md#feature-flags) documentation for more details on configuring feature flags.

### Discover Data Products

Discover Data Products by opening Govern → Data Products, or navigating directly to /dataProducts.

#### Data Product Home Page

<p align="center">
  <img width="70%" alt="Data Product home page listing published Data Products" src="https://raw.githubusercontent.com/datahub-project/static-assets/3ca67aad505de1157a5c5a14ef527dd2d88a1cd1/imgs/data_products/dataproducts-marketplace-discovery.png"/>
</p>

The Data Product Home page shows:

- Summary cards: total Data Products, Applications (or Domains if Applications are off), Last Created
- Recent Data Products, with owners, domain, tags, and deprecation when present
- **Create Data Product** to add a new Data Product without leaving the Data Product landing page

#### Data Product sidebar

The left sidebar lists Data Products. Expand a row to load **direct children** (not the full subtree at once). Scroll to load more. Opening a product keeps this sidebar visible; ancestors of the selected product expand automatically.

##### Search and Filters

Use the sidebar search box to find products by name. Apply filters for Domain, owner, tags, glossary terms, and Application (when Applications are enabled). Search/filter mode shows a flat result list instead of the tree; clear filters to return to the hierarchy.

##### Opening a Data Product

Click a product in the sidebar or on the home page to open /dataProduct/:urn. The Data Product sidebar stays on the left. From here you can manage the data product, add assets, edit documentation, view Output Ports, Assets, Lineage, Properties, sub-products and assets.

##### Data Product Profile

<p align="center">
  <img width="70%" alt="Data Product profile page showing Output Ports, Assets, and Lineage tabs" src="https://raw.githubusercontent.com/datahub-project/static-assets/3ca67aad505de1157a5c5a14ef527dd2d88a1cd1/imgs/data_products/dataproducts-marketplace-profile.png"/>
</p>

The Data Product profile includes:

- **Summary → Assets** — assets associated with the Data Product
- **Summary → Sub-products** — direct children in the hierarchy; hidden when the product has no children
- **Output Ports tab** — full list of output-port assets
- **Move** (profile menu) — set or clear the parent without editing name/description/assets

Breadcrumbs show Domain → immediate parent.

##### Data Product Lineage

<p align="center">
  <img width="70%" alt="Lineage view for a Data Product" src="https://raw.githubusercontent.com/datahub-project/static-assets/3ca67aad505de1157a5c5a14ef527dd2d88a1cd1/imgs/data_products/dataproducts-lineage.png"/>
</p>

Data Product lineage enables users to visually discover assets in a data product and understand the associations between assets in data products.

### Define Data Product Hierarchy

Data Products can nest under other Data Products via an optional `parentDataProduct` pointer or from the DataHub UI, forming a multi-level taxonomy.

Key behaviors:

- A Data Product may have at most one parent (a tree, not a DAG).
- Nesting depth is arbitrary.
- A child may belong to a different Domain than its parent; Domain membership is independent of the parent-child relationship.
- Permissions remain scoped to each Data Product's own Domain; **Manage Data Products** privilege is not inherited from the parent.
- A product cannot be moved under one of its own descendants.
- A product with child Data Products cannot be deleted, hard or soft. Delete the children or move them to another parent first. Only direct children are checked, and soft-deleted children do not block the delete. In the UI, **Delete** is disabled while the product has children the user can see; if a child is hidden from the user, the server still rejects the delete. Rolling back an ingestion run is not blocked.

<p align="center">
  <img width="70%" alt="Move dialog for re-parenting a Data Product in the hierarchy" src="https://raw.githubusercontent.com/datahub-project/static-assets/3ca67aad505de1157a5c5a14ef527dd2d88a1cd1/imgs/data_products/dataproducts-hierarchy-move.png"/>
</p>

You can set the parent when creating or editing a Data Product in the UI or declare it in YAML:

```yaml
id: portfolio_analytics
domain: Trading
display_name: Portfolio Analytics
description: Internal product derived from the vendor equities feed.
parent_data_product: urn:li:dataProduct:vendor_equities
assets:
  - urn:li:dataset:(urn:li:dataPlatform:snowflake,analytics.portfolio_summary,PROD)
```

`parent_data_product` accepts a fully-qualified Data Product URN or a resolvable id/name (same resolution rules as `domain`).

#### Create a child Data Product via API

To create a Data Product directly under an existing parent, pass `parentDataProduct` to the `createDataProduct` GraphQL mutation (`POST /api/graphql`):

```graphql
mutation {
  createDataProduct(
    input: {
      id: "portfolio_analytics"
      domainUrn: "urn:li:domain:trading"
      properties: {
        name: "Portfolio Analytics"
        description: "Internal product derived from the vendor equities feed."
        parentDataProduct: "urn:li:dataProduct:vendor_equities"
      }
    }
  ) {
    urn
    parentDataProducts {
      urn
    }
  }
}
```

The parent is saved in the same write as the product, so a failed request never leaves a product without its parent.

When a Data Product is created, or its parent changes, through any API (GraphQL, OpenAPI, Rest.li, YAML, or the Python SDK), the write is rejected, and nothing is written, if the new parent:

- is not a Data Product URN,
- does not exist (a parent created in the same request counts as existing),
- is the product itself, or
- is one of the product's own descendants.

If a parent in the same request is rejected, its children in that request are rejected too. Only a new or changed parent is checked, so a product whose parent was later deleted can still be edited.

#### Query the hierarchy via API

A single `dataProduct` GraphQL query returns a product's parent, its ancestors and its direct children:

```graphql
query {
  dataProduct(urn: "urn:li:dataProduct:vendor_equities") {
    urn
    properties {
      name
      # The direct parent. Null for a top-level product.
      parentDataProduct {
        urn
        properties {
          name
        }
      }
    }
    # Ancestors, nearest first, up to the top-level product.
    parentDataProducts {
      urn
    }
    # The direct children.
    childDataProducts(input: { query: "*", count: 50 }) {
      total
      nextScrollId
      searchResults {
        entity {
          urn
          ... on DataProduct {
            properties {
              name
            }
          }
        }
      }
    }
  }
}
```

`childDataProducts` returns up to `count` children per call. When `nextScrollId` is not null, pass it as `scrollId` in the next call's `input` to get the next page. Use `count: 0` to get only `total`. Grandchildren are returned by querying `childDataProducts` on each child. `parentDataProducts` returns up to 20 ancestors, nearest first. It does not filter by view permission, so it includes ancestors the caller cannot view. The page header shows only the direct parent (`properties.parentDataProduct`) and the domain. To list top-level products, use `getRootDataProducts(input: { start: 0, count: 25 })`.

A product's role in the hierarchy follows from the same response:

| Role                      | `properties.parentDataProduct` | `childDataProducts.total` |
| ------------------------- | ------------------------------ | ------------------------- |
| Child                     | set                            | 0                         |
| Parent                    | null                           | greater than 0            |
| Both a child and a parent | set                            | greater than 0            |
| Not part of a hierarchy   | null                           | 0                         |

Roles change when the parent pointer changes, whether through the UI, the `moveDataProduct` mutation, OpenAPI, Rest.li or YAML:

- **Assigning a parent:** the product becomes a child, and the new parent becomes a parent.
- **Removing a parent** (`moveDataProduct` with `parentDataProduct` set to null): the product is no longer a child. The old parent stops being a parent if this was its last child.
- **Moving to another parent:** both of the above apply, to the old parent and the new one.
- **Deleting a child:** the parent stops being a parent once its last child is deleted. Soft-deleted children are not counted.
- **Deleting a parent:** blocked while the parent has children.

A product's own `parentDataProduct` changes as soon as the write succeeds. The parent's `childDataProducts` comes from the search index, so it reflects the change after indexing completes.

### Creating a Data Product (YAML + git)

DataHub ships with a YAML-based Data Product spec for defining and managing Data Products as code.

Here is an example of a Data Product named "Pet of the Week" which belongs to the **Marketing** domain and contains three data assets, followed by the JSON Schema spec for a DataHub data product file.

<!-- prettier-ignore-start -->
```yaml
# Inlined from /metadata-ingestion/examples/data_product/dataproduct.yaml
id: pet_of_the_week
domain: Marketing
display_name: Pet of the Week Campaign
description: |-
  This campaign includes Pet of the Week data.

# List of assets that belong to this Data Product
assets:
  - urn:li:dataset:(urn:li:dataPlatform:snowflake,long_tail_companions.analytics.pet_details,PROD)
  - urn:li:dashboard:(looker,dashboards.19)
  - urn:li:dataFlow:(airflow,snowflake_load,prod)

output_ports:
  - urn:li:dataset:(urn:li:dataPlatform:snowflake,long_tail_companions.analytics.pet_details,PROD)

owners:
  - id: urn:li:corpuser:jdoe
    type: BUSINESS_OWNER
  - id: urn:li:corpuser:fbar
    type: urn:li:ownershipType:architect  # Maps to a custom ownership type

# Tags associated with this Data Product
tags:
  - urn:li:tag:adoption

# Glossary Terms associated with this Data Product
terms:
  - urn:li:glossaryTerm:ClientsAndAccounts.AccountBalance

institutional_memory:
  elements:
    - title: URL for campaign
      description: |-
        Go here to see the campaign.
      url: https://example.com/pet_of_the_week

# Custom Properties
properties:
  lifecycle: production
  sla: 7am every day

```
<!-- prettier-ignore-end -->

:::note

When bare domain names like `Marketing` is used, `datahub` will first check if a domain like `urn:li:domain:Marketing` is provisioned, failing that; it will check for a provisioned domain that has the same name. If we are unable to resolve bare domain names to provisioned domains, then yaml-based ingestion will refuse to proceed until the domain is provisioned on DataHub.

This applies to other fields as well, such as owners, ownership types, tags, and terms.

:::

You can also provide fully-qualified domain names (e.g. `urn:li:domain:dcadded3-2b70-4679-8b28-02ac9abc92eb`) to ensure that no ingestion-time domain resolution is needed.

```json
{
  "$defs": {
    "InstitutionMemory": {
      "additionalProperties": false,
      "properties": {
        "elements": {
          "anyOf": [
            {
              "items": {
                "$ref": "#/$defs/InstitutionMemoryElement"
              },
              "type": "array"
            },
            {
              "type": "null"
            }
          ],
          "default": null,
          "title": "Elements"
        }
      },
      "title": "InstitutionMemory",
      "type": "object"
    },
    "InstitutionMemoryElement": {
      "additionalProperties": false,
      "properties": {
        "url": {
          "title": "Url",
          "type": "string"
        },
        "description": {
          "title": "Description",
          "type": "string"
        }
      },
      "required": [
        "url",
        "description"
      ],
      "title": "InstitutionMemoryElement",
      "type": "object"
    },
    "Ownership": {
      "additionalProperties": false,
      "properties": {
        "id": {
          "title": "Id",
          "type": "string"
        },
        "type": {
          "title": "Type",
          "type": "string"
        }
      },
      "required": [
        "id",
        "type"
      ],
      "title": "Ownership",
      "type": "object"
    }
  },
  "additionalProperties": false,
  "description": "This is a DataProduct class which represents a DataProduct\n\nArgs:\n    id (str): The id of the Data Product\n    domain (str): The domain that the Data Product belongs to. Either as a name or a fully-qualified urn.\n    owners (Optional[List[str, Ownership]]): A list of owners and their types.\n    institutional_memory (Optional[InstitutionMemory]): A list of institutional memory elements\n    display_name (Optional[str]): The name of the Data Product to display in the UI\n    description (Optional[str]): A documentation string for the Data Product\n    tags (Optional[List[str]]): An array of tags (either bare ids or urns) for the Data Product\n    terms (Optional[List[str]]): An array of terms (either bare ids or urns) for the Data Product\n    assets (List[str]): An array of entity urns that are part of the Data Product\n    parent_data_product (Optional[str]): Parent Data Product as a name or fully-qualified urn.",
  "properties": {
    "id": {
      "title": "Id",
      "type": "string"
    },
    "domain": {
      "title": "Domain",
      "type": "string"
    },
    "assets": {
      "anyOf": [
        {
          "items": {
            "type": "string"
          },
          "type": "array"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "Assets"
    },
    "display_name": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "Display Name"
    },
    "owners": {
      "anyOf": [
        {
          "items": {
            "anyOf": [
              {
                "type": "string"
              },
              {
                "$ref": "#/$defs/Ownership"
              }
            ]
          },
          "type": "array"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "Owners"
    },
    "institutional_memory": {
      "anyOf": [
        {
          "$ref": "#/$defs/InstitutionMemory"
        },
        {
          "type": "null"
        }
      ],
      "default": null
    },
    "description": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "Description"
    },
    "tags": {
      "anyOf": [
        {
          "items": {
            "type": "string"
          },
          "type": "array"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "Tags"
    },
    "terms": {
      "anyOf": [
        {
          "items": {
            "type": "string"
          },
          "type": "array"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "Terms"
    },
    "properties": {
      "anyOf": [
        {
          "additionalProperties": {
            "type": "string"
          },
          "type": "object"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "Properties"
    },
    "external_url": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "External Url"
    },
    "output_ports": {
      "anyOf": [
        {
          "items": {
            "type": "string"
          },
          "type": "array"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "Output Ports"
    },
    "parent_data_product": {
      "anyOf": [
        {
          "type": "string"
        },
        {
          "type": "null"
        }
      ],
      "default": null,
      "title": "Parent Data Product"
    }
  },
  "required": [
    "id",
    "domain"
  ],
  "title": "DataProduct",
  "type": "object"
}

```

To sync this yaml file to DataHub, use the `datahub` cli via the `dataproduct` group of commands.

```shell
datahub dataproduct upsert -f user_dataproduct.yaml
```

### Keeping the YAML file sync-ed with changes in UI

The `datahub` cli allows you to keep this YAML file synced with changes happening in the UI. All you have to do is run the `datahub dataproduct diff` command.

Here is an example invocation that checks if there is any diff and updates the file in place:

```shell
datahub dataproduct diff -f user_dataproduct.yaml --update
```

This allows you to manage your data product definition in git while still allowing for edits in the UI. Business Users and Developers can both collaborate on the definition of a data product with ease using this workflow.

### Advanced cli commands for managing Data Products

There are many more advanced cli commands for managing Data Products as code. Take a look at the [Data Products section](./cli.md#dataproduct-data-product-entity) on the CLI reference guide for more details.

### What updates are planned for the Data Products feature?

The following features are next on the roadmap for Data Products

- Support for marking data assets in a Data Product as private versus shareable for other teams to consume
- Support for declaring data lineage manually to upstream and downstream data products
- Support for declaring logical schema for Data Products
- Support for semantic versioning of the Data Product entity

### Related Features

- [Domains](./domains.md)
- [Glossary Terms](./glossary/business-glossary.md)
- [Tags](./tags.md)
