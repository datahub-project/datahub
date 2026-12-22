"""Cranfield plus the longtail-ecommerce catalog, scored by separate judgments.

This directory is a normal multi-file datapack. `index.json` lists only MCP shards.
`judgments.json` is test metadata and is not ingested by `datahub datapack load`.
`03-longtail-ecommerce.json` is the companions catalog followed by the ecommerce
catalog. `04-longtail-ecommerce-timeseries.json` is the profile shard. Search tests
load this datapack and do not read Elasticsearch index snapshots.

Regenerate judgments, Cranfield, and the probes with:

```bash
python3 metadata-ingestion/tests/unit/search_quality/generate_search_quality_pack.py
```

The generator leaves both longtail-ecommerce shards in place, and it leaves
`08-stage2-default.json` in place. That shard is pack data and is not rebuilt.
`stage2-default` grades live in `judgments.cloud.json` and are not part of the OSS
backport patch. The ecommerce entities
were normalized from `datahub-project/static-assets` `datapacks/showcase-ecommerce`
at commit `a4228e9f9e9c6ca4ccb453528448fca07170ce88` and are not rebuilt from that
snapshot. Provenance is in `source/showcase-ecommerce/provenance.json`. The profile
shard is not rebuilt.

Cranfield (Cleverdon, 1400 abstracts, 225 queries, graded qrels) is adapted for internal
search testing. Each abstract is one dataset: the title is the name and the abstract is
the description. Author and bibliography are not searchable fields.

Two quirks of the source files decide whether the benchmark measures anything at all:

- `cran.qry` labels its queries with the original Cranfield numbers, which skip values and
  reach 365, but `cranqrel` numbers the same 225 queries 1..225 by their order in that
  file. Position is the only valid join key. Joining on the label scores most queries
  against another query's documents and leaves the rest with no grades.
- `cranqrel` grades run the other way from a gain scale: 1 is a complete answer, 4 is of
  minimum interest, and -1 is of no interest. The generator flips them so that a larger
  `relevance` in `judgments.json` always means more relevant.

The `longtail-ecommerce` queries use the same gain scale. A 4 is the asset whose name, title, or
description is the query. A 3 is that asset on another platform or a close variant. A 2 is a
related asset a user would still open. A 1 is a neighbor. `longtailEcommerceNdcgAt10` is the mean
nDCG@10 of those queries on the template path. `javaBuilderLongtailEcommerceNdcgAt10` is the same
mean with template execution skipped. The `keyword-probe` queries are pass/fail constraints on the
template path: top hit, order, presence, and name/qualified-name relationships. `ui-filter-shared-token`
records the unquoted filter query and the one-token overlap it must not admit. `tag-four-part-name`
records the four-part tag name and passes on the light rung. `entity-boost` compares one glossary term, glossary
node, data product, domain, and dataset that share a name and description. `entity-search` checks
that one imported user and one imported group are findable. Neither group is part of an nDCG mean.
The `autocomplete` queries are also pass/fail and stay out of both nDCG floors: a two-character
prefix of a name that does not occur in Cranfield, a one-character prefix of the rank users, and a
prefix that matches nothing.

Two kinds of judgment are kept apart. Ground truth is `benchmark` (Cranfield qrels) and
`longtail-ecommerce` (the 4/3/2/1 scale applied to catalog text). Those are the only groups in an
nDCG mean, and a grade has to be defensible from the asset's name, title, description, or field
text. Mechanism probes encode a ranking rule and stay out of both means: `entity-boost`,
`entity-search`, `structured-property`, `sort`, `field-probe`, `autocomplete`, and
`keyword-probe`. `quickstart-search` is pass/fail like the other probes but stays out of both nDCG floors. It runs
the query `sample` against three camelCase datasets (`SampleKafkaDataset`, `SampleHdfsDataset`,
`SampleHiveDataset`) that the quickstart smoke suite also searches. The report is written before
the check, and the test fails if either probe misses or the judgments do not load. `entity-boost` gives a glossary term, glossary node, data
product, domain, and dataset one shared name and description. The glossary term and
data product may lead in either order, and both stay in the top three with the dataset.
The glossary node probe expects the data product ahead of the node. Shipped
`entityTypeBoosts` are glossary term and node 10, domain and data product 5, and dataset
unweighted. These probes are not evidence that those weights are the right product choice.

Each engine writes one JSON file per gate to
`metadata-io/build/reports/search-quality/<engine>-<metric>.json` before the floor check. A named
profile writes `<engine>-<profile>-<metric>.json` so two profiles of one engine keep both files.
OpenSearch 3 uses the `opensearch3` name so it does not overwrite the OpenSearch 2 report. Each
query and each probe records its top hits with rank, urn, name, score, and relevance. When the
metadata-io job fails, CI uploads that directory as `Search Quality (metadata-io <suite>)` and
keeps it for one day.

## The business-name-oriented tier profile

`index.business-name-oriented-tiers.json` and `judgments.business-name-oriented-tiers.json` add a petshop catalog
and five probe groups on top of the core pack. The generator writes both shards and the
judgments. `SearchQualityBusinessNameOrientedTiersV3OpenSearchTest` and
`SearchQualityBusinessNameOrientedTiersV3ElasticSearchTest` run them.

The profile is for Search V3 only. A stored search template ranks it, and the Java query
builder of Search V2.5 and a Search V2 index do not use search templates, so nothing here
describes or changes them.

The business-name-oriented tier profile checks that a deployment can configure keyword search to rank in
fixed tiers by how well a plainly typed query matches an asset's name or alternative name. The
ranking is built from a stored search template and is opt-in; the profile does not judge the
default ranking, which is unchanged. Results come in fixed tiers, and a stronger tier always
ranks above a weaker one. Words are the query or a name split on any separator, ignoring case:
`adopted pet`, `adopted_pet` and `Adopted-Pet` are the same two words. An alternative name is the
value of a structured property that an admin has marked as another name for the asset, here the
business name. Best first:

1. Exact match on the name: the name's words are the query's words.
2. Exact match on an alternative name.
3. Prefix match on the name: the name starts with the query's words and continues.
4. Prefix match on an alternative name.
5. All-words match on the name: the name has every query word.
6. All-words match on an alternative name.
7. Path match: the path has the query's words together, such as a schema named `adopted_pet`.
8. Any-word match.

A name comes before an alternative name that matches equally well. Inside tiers 5 and 6, a name
stored with spaces or an alternative name with the query's words next to each other ranks above
one with other words between them: `gecko basking` finds `Evening Gecko Basking Daily Log` before
`Evening Gecko Heat Basking Log`. A name joined by underscores has no such step.

A match is by words, however they are typed and however a name joins them. `big dog` and
`big_dog` both find the table named `big_dog`, before `big_dog_walks`, before
`big_green_dog_walks`, and the same holds for names stored with spaces.

`exact-as-typed` is the headline case. A name typed exactly as it is stored, ignoring case, is an
exact match and comes first: `big_dog` finds the table named `big_dog`, and the table known only by
a key that ends in `big_dog`, before `big_dog_foo`, `8348342_big_dog`, `big_hairy_dog` and a table
with a `big_dog` column. A second pair does the same for an uppercase name with a dotted key and a
wide schema.

Several alternative-name properties can hold values on one asset. The `business-name-oriented-tiers` group pins
that a match is made inside one value: two values that each hold one of the query's words are an
any-word match, an exact value beside a weaker value makes the asset an exact match, and the
same value in two properties ranks in the properties' order.

`flood` pins that a flood of weaker matches does not push a stronger match down: popular tables
that hold the word in a column, hundreds of alternative names that are prefix matches. Those
probes read the first page. An alternative name set on a column belongs to the column: one probe
pins that it does not lift the column's dataset above a dataset matched by its name.

`tier-paging` checks the pages after the first. It walks a flood page by page and holds two
things:

- The pages are stable: read page by page, a flood is the same results in the same order as one
  large page.
- The pages stay in tier order. Each walk lists the flood's assets by tier, as the generator
  wrote them, and a result's tier is read from that list, not from its score. No result repeats,
  every result is an asset of the flood, a result is never in a better tier than the one before
  it, and a tier starts only after every asset of the tiers above it has been returned.

The deep flood is 333 datasets for `axolotl lagoon` in nine tiers of uneven size: an exact name,
an exact value of each of the three alternative-name properties, a name prefix, a business name
prefix, every word in the name, every word in the business name, and one word. Some tiers end
inside a page and some on a page edge. It is walked to its end at 10 results a page, which is
34 pages, and again at 20 a page, and every one of the 333 must come back. The `grooming` flood
is walked for six pages of 10 across its first three tiers.

A second deep flood covers the tiers that match by words: 335 datasets for `tapir meadow`, typed
with a space, whose names and business names are joined by an underscore or a hyphen. Its
eleven tiers are an exact name as typed, an exact name with other separators, an exact business
name, an exact SKU, a name prefix, a business name prefix, the words next to each other in the
name, every word in the name, the words next to each other in the business name, every word in
the business name, and one word. It is walked the same way, 34 pages at 10 a page.

A third deep flood has every tier of the template in it, for datasets and columns: 336 results
for `ibex ravine` in 25 tiers. Beside the tiers of the other two floods it has a dataset known
only by its key, an exact column and a column prefix, the fourth and fifth alternative-name
properties, a value of a further property or one typed with other separators, a name with a
plural ending, every word in a column, the path, and a name that starts inside a word. It is
walked the same way, 34 pages at 10 a page.

The profile does not walk to the deepest page a search can reach. A keyword search pages with
`from` and `size`, and the engine rejects a page that ends past `index.max_result_window`, which
DataHub leaves at the engine's default of 10,000: page 1,000 at 10 results a page, and page 500
at 20 a page. A walk that deep needs a flood of 10,000 assets.

`name-order` runs the long-tail queries of the core pack under the same template. Each probe lists
checks that hold for any query, read from the names its results matched on: an exact match comes
first, name matches come in tier order, no result matched only through its columns is above a
name match, the same case comes first among exact matches, and a dotted query brings the asset
whose path ends with it first. A few more probes pin orders that catalog is known by, such as
`collaborative_actionitems` before `collaborative_actionitems_old`.

The probes do not test a template's syntax. They test whether a deployment can configure Search V3
to return these tiers, using only what a deployment may change: structured property definitions
and a stored search template. `12-business-name-oriented-tiers-definitions.json` carries both. Each probe names
that template in `searchTemplate`, which the test passes as a search flag, so the core judgments
keep the shipped templates. The template is one constant score per tier inside a `dis_max`. It
needs no mapping file and no analyzer file. It matches the query as typed, in any case, and it
also matches by words: it reads the `separatedWords` and `separatedPattern` variables, which are
always in the render context. The tiers that match by words are `wildcard` clauses on a lowercase keyword, and
every pattern begins with the first word typed: `big?dog` for a name that is exactly those words
and `big?dog*` for a name that starts with them. The engine reads only the names that begin with
that word. No pattern begins with a wildcard, which would read every distinct name in the index,
and a unit test of the pack holds that.

The template reads three kinds of field, and the profile's tests turn on
`ELASTICSEARCH_ENTITY_INDEX_V3_TEMPLATE_FIELDS_ENABLED` for `display_name`, `path_segments` and
`user_defined_1`. An asset's names come
from `display_name`, which leaves out the path that `name` also holds, so a table under
`adopted_db.pet_area` is not a name match for `adopted pet`. The path comes from
`path_segments`, which holds a dataset key as its whole segments. An alternative name comes
from its property's own field, or from `user_defined_1`, the general-purpose field a property
is copied into with `searchConfiguration.copyTo`.

The profile defines 100 alternative-name properties. The first five, in listed order, are read
on their own fields: each has an exact, a prefix and an all-words tier of its own, so the five
keep their order among themselves and a match never joins words of two values. Every further
property shares one tier of each kind, read from `user_defined_1`, below those of the five. The
shared properties have no order among themselves, and the shared all-words tier is a phrase with
less slack than the 100 positions between two values, so it also stays inside one value. The
template is the same size at 5 properties and at 100.

A dataset with no name aspect has no `display_name`; its name is the last segment of its key.
`path_segments` holds each segment as one word, and its `length` subfield counts them. For each
depth up to eight the template has one tier: a key of that many segments whose last segment is
the query's words, however they are joined. `gecko`, `reef tank` and `unnamed otter log` then
find the dataset whose key ends with those words, one step below a dataset that has the name in
a name aspect, and a dataset under a schema named like the query is not an exact match. The
pattern is matched against a segment from its first character, so it
still begins with the first word typed. The engine's `pattern` analyzer cuts a key at every
character that is not a letter, a digit or an underscore: a dot, a slash and a hyphen all end a
segment. An S3 key therefore ranks by the part after its last slash. The `name-order` checks
grade a dataset with no name aspect the same way: its last key segment can be an exact or a
prefix match, and a match on any other segment of its key is another match on the name. The
suite those checks come from graded such a dataset by its whole key.

The path tier reads `path_segments` too, with the query as typed: a table under a schema called
`kibble` is a path match for `kibble`, and one under `kibble_db` is not. A query typed with a
space does not reach a segment joined by an underscore there. No pattern that begins with the
typed text reaches a name that ends with the query, or words next to each other inside a name
joined by underscores, so the profile has no probe for those. A name that differs from the query only by a plural ending is matched on the stemmed subfield,
one step below the all-words tier, so `dog breeds` ranks `dog_breed_characteristics` above the
names that match one word. Across separators an alternative name is matched on `user_defined_1`, so the
five properties with tiers of their own keep their order for a value typed as stored and share
one tier for a value typed with other separators.

Until this pack is on `master`, load the checkout instead of the registry name:

```bash
datahub datapack load search-quality \
  --url file://$PWD/metadata-io/src/test/resources/datapacks/search-quality/index.json \
  --trust-custom --no-time-shift
```

## Tests that still use `sample_data`

These stay on the old `sample_data` fixture until the cleanup follow-up. Their whole-index
counts assume that corpus alone:

- `SampleDataFixtureElasticSearchTest`
- `SampleDataFixtureOpenSearchTest`

Both extend `SampleDataFixtureTestBase` (mappings, aggregations, scroll, autocomplete,
analyzers, and exact counts). Search ranking runs from this pack. `search_lineage` stays
the graph-walk fixture and is not part of this pack. Cleanup is tracked as a follow-up to
move `sample_data` onto this pack and delete the old dumps.
