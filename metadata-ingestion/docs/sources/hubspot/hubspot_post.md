### Capabilities

#### Objects and properties

Every standard object that is activated in the account and readable with the credential becomes a dataset, as does every custom object. Properties become schema fields; enumeration options, pipeline stages and calculated-property formulas are added to the field description, and `hs_object_id` is marked as the key. With `ingest_tags`, each field is tagged with its property group and, for sensitive properties, with `hubspot_sensitive` or `hubspot_highly_sensitive`. Set `include_sensitive_properties: false` to leave sensitive property definitions out.

#### Associations

HubSpot associations are many-to-many and have no foreign key column, so each association label between two object types is emitted as a foreign key between the `hs_object_id` fields of both objects, in both directions.

#### Lineage

- **Forms**: each form field that writes to a property links the form field to that property, and the form to the object.
- **Segments**: a segment takes its member object, the objects whose properties its filters use, and the forms and segments it filters on as upstreams. The filtered properties feed the segment's `hs_object_id` field.
- **Workflows**: the enrollment trigger reads the properties, segments and forms in its enrollment criteria. Each action reads the properties in its branches and inputs, and an "edit record" action writes the property it sets. Actions are chained in their run order, and an action that enrolls records in another workflow feeds that workflow's trigger.
- **Calculation properties**: a property defined by a calculation formula takes the other properties of the same object that its formula reads as field upstreams.
- **Data sync** (beta, `include_data_sync`): each data sync connection links a CRM object to the object of the connected app it syncs with, in the connection's direction, and each enabled field mapping links the two fields. A two-way connection links both ways. Lineage into HubSpot replaces the object's stored lineage like form lineage does; lineage out of HubSpot is added to the app's dataset as a patch, so lineage another source plugin stores on it is kept, and an edge to a connection that no longer exists stays until you remove it.

#### Data sync accounts

HubSpot's data sync API does not say which app a connected account belongs to, so map each account to its DataHub platform in `data_sync_accounts`, keyed by the account id or the account identifier, such as the org URL; identifiers match with or without a scheme or capitals. Use the platform instance and env that the app's own source plugin uses, so the lineage joins its datasets; env defaults to this source plugin's `env`. Datasets are named after the app's object types as the data sync API reports them, for example `Contact` for Salesforce. Connections of accounts that are not mapped get no lineage, and the report warns about each such account.

```yaml
include_data_sync: true
data_sync_accounts:
  my-org.my.salesforce.com:
    platform: salesforce
```

#### Lineage from Airbyte and Fivetran

Airbyte and Fivetran already name their HubSpot source platform `hubspot`, so their lineage points at this platform. Airbyte's HubSpot streams use the same API plural names as this source plugin (`contacts`, `deals`), so its lineage joins these datasets when both use the same platform instance. Fivetran names its HubSpot tables in the singular (`contact`, `deal`), so its lineage does not join them.

#### Profiling

With `profiling.enabled`, each object gets its record count from HubSpot's record limits API, and each HubDB table its row count. No record values are read.

### Limitations

- Forms, workflows and reporting use HubSpot's `2027-03-beta` API until it becomes generally available; HubSpot may still change those responses. Workflow actions of a type the source plugin does not know are ingested without lineage and counted in the report.
- The reporting API does not expose a report's query, so reports have no lineage to objects.
- HubSpot-defined calculated properties and rollups do not expose their formula, so they have no field lineage.
- Data sync uses HubSpot's `2027-03-beta` API, and composite field mappings, which combine several remote fields, have no field lineage.
- Webhook URLs, custom code and secrets of workflow actions are never ingested.
- Users are shared with identity providers, so stale-entity removal never soft-deletes them; teams are removed like other entities.
- HubSpot's daily API budget is shared with every other integration in the account. A run makes a few requests per object and per object pair, plus one request per page of segments, forms, workflows and tables.

### Troubleshooting

#### A family of metadata is missing and the run reports a failure

The family could not be read: most often the credential lacks its scope, and the failure then names the missing scopes. Grant the scope from the table in Prerequisites, or turn the matching `include_*` option off. While a family fails, stale-entity removal is skipped so nothing is deleted.

#### An object is missing and the run reports an Object Not Read failure

The object's properties could not be read, usually because the credential lacks the object's `crm.schemas.<object>.read` scope. The other objects are still ingested, and stale-entity removal is skipped for the run.

#### An object is missing without a failure

HubSpot-defined objects that are not activated in the account are skipped and listed under `unavailable_objects` in the report.

#### The run stops with a rate limit error

HubSpot returned its daily limit, which resets at midnight in the account's time zone. Retrying sooner only uses the next day's budget. The ten-second limit is retried automatically; lower `requests_per_ten_seconds` if other integrations share the account.
