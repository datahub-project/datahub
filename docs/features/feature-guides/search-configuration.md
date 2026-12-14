---
title: Search Configuration
description: "Choose the search filters people see and what each search result shows for your whole organization, from Settings > Search Configuration in DataHub Cloud."
visible-if:
  searchConfigurationEnabled: true
---

import FeatureAvailability from '@site/src/components/FeatureAvailability';

# Search Configuration

<FeatureAvailability saasOnly stage="public-beta" />

Admins can choose the filters people see on the search page and what each search result shows, from **Settings > Search Configuration**. The settings apply to everyone in your organization. For how people use search, see [Search](../../how/search.md).

Search configuration is off by default. To turn it on, contact your DataHub Cloud representative.

## Permissions

You need the **Manage Global Settings** privilege to open **Settings > Search Configuration** and save changes.

## Search Results Page

- **Default sort**: the sort the search page uses when someone opens it, such as Relevance. **Most Queried** and **Most Viewed** are also available in the **Sort by** menu. The default sort applies on the search page only; asset lists on domain, glossary term and other pages keep their own sort.
- **Show the Navigate sidebar**: turn the Navigate sidebar on the search page on or off.

## Filters

- **Filters to show**: pick the built-in filters, such as Type, Platform, Owner, Domain, Glossary term, Tag and Data product, and any structured properties people should be able to filter on.
- **Filter order**: drag the filters into the order you want. The filter bar shows up to 8 filters that have values, fewer on a narrow screen, and the rest appear under **More**. A filter with no values in the current results is skipped and the next one moves up.
- **Quick filters under the bar**: show no quick filters, the recommended ones, or the top values of one built-in filter.

The filters you pick also appear in the search bar's dropdown and on the Data Products page.

When search configuration is on, structured property filters are managed here. A structured property's own **Show in search filters** setting points to this page instead. Until an admin saves filters, search keeps showing the default filters, including the structured properties marked **Show in search filters**.

The live preview shows the filter bar with real values from your catalog. Trying filters in the preview doesn't change anything.

## What Each Search Result Shows

Every search result uses one card layout, whatever the asset's type.

- **Title**: the asset name, or a structured property such as a business name. When the property is empty on an asset, the card shows the asset name.
- **Fields to show**: the header always shows the asset's name, platform, health, lineage and **View in platform**. You can hide **Type**, **Location** and **Description**. Below the header, pick from fields such as Owners, Domain, Glossary terms, Tags, Data product, Logical model, Most queried, Top users, Last updated, Row count, Physical platforms, Siblings and structured properties.
- **Rows**: drag fields into numbered rows and between rows to arrange the card. Use **Add row** for more rows. Fields with no value on an asset are skipped, and an empty row isn't shown.

**Siblings** shows a dataset's other sibling assets, such as the dbt model and its warehouse table, as logos that list every sibling when you hover. It's available when siblings appear as separate search results.

The live preview shows the card on sample assets. Use **Preview as** to see a typical asset, one with missing information, or one with lots of values, and switch between the **Compact** and **Full** views.

People can switch search results between the **Compact** and **Full** views on the search page. Results open in the compact view until someone picks a view, and their browser remembers the choice.

## Resetting to Defaults

Select **Reset to defaults**, then **Save changes**, to go back to DataHub's default filters and search result card.
