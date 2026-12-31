---
title: What is RDF? Turtle, SKOS and OWL for data teams
description: "RDF (Resource Description Framework) is the W3C standard for recording facts as triples. Write a SKOS glossary in Turtle, validate it, and import it into DataHub."
---

# What is RDF? Turtle, SKOS and OWL for data teams

RDF (Resource Description Framework) is a W3C standard for recording facts as triples. Each triple has a subject, a predicate, and an object: “Completed order” (subject) “has the broader term” (predicate) “Order” (object) ([RDF 1.1 Concepts](https://www.w3.org/TR/rdf11-concepts/#section-triples)). Turtle is a readable text format for RDF. SKOS (Simple Knowledge Organization System) is the RDF vocabulary for glossaries and taxonomies ([SKOS primer](https://www.w3.org/TR/skos-primer/)). Write RDF 1.1 Turtle today: RDF 1.2 isn't a finished W3C standard yet ([status](#rdf-12-should-i-use-it-yet)).

**If you've been told your AI agents need an ontology, a business glossary is a practical place to start: shared names, synonyms, definitions, and hierarchy. In RDF, that's SKOS, written in Turtle.** This page shows how to write one, check it, import it into DataHub, and attach its terms to your tables so agents can use them.

If your glossary only needs to live in DataHub, DataHub's [YAML business glossary](../generated/ingestion/sources/business-glossary.md) is simpler. Use RDF when the glossary is shared with other tools, or already exists as SKOS.

## What does a glossary look like in Turtle?

Save this as `glossary.ttl`. It defines three concepts and places Completed order under Order:

<!-- generated:turtle start -->

```turtle
PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
PREFIX ex: <https://example.org/glossary/>

ex:BusinessGlossary a skos:ConceptScheme .

ex:Customer a skos:Concept ;
    skos:inScheme ex:BusinessGlossary ;
    skos:prefLabel "Customer"@en ;
    skos:altLabel "Buyer"@en ;
    skos:definition "A person or organization that purchases goods or services."@en .

ex:Order a skos:Concept ;
    skos:inScheme ex:BusinessGlossary ;
    skos:prefLabel "Order"@en ;
    skos:altLabel "Purchase order"@en ;
    skos:definition "A request to purchase goods or services."@en .

ex:CompletedOrder a skos:Concept ;
    skos:inScheme ex:BusinessGlossary ;
    skos:prefLabel "Completed order"@en ;
    skos:altLabel "Fulfilled order"@en ;
    skos:definition "An order for which all goods or services have been delivered."@en ;
    skos:broader ex:Order .
```

<!-- generated:turtle end -->

`PREFIX` abbreviates Internationalized Resource Identifiers (IRIs): `ex:Customer` means `https://example.org/glossary/Customer`. Choose your own base, such as a domain your organization controls. `a` means “is an instance of.” `prefLabel` names a concept, `altLabel` gives a synonym, and `definition` explains it. `@en` marks English. A semicolon continues the same subject, and a period ends its block ([Turtle syntax](https://www.w3.org/TR/turtle/#language-features)).

For DataHub, give each term its own path (`/glossary/Customer`, not `/glossary#Customer`): the importer ignores the part after `#`.

`skos:ConceptScheme` names a glossary or vocabulary, and `skos:inScheme` assigns concepts to it. `broader` and `narrower` express the same hierarchy in opposite directions. One direction suffices ([SKOS reference](https://www.w3.org/TR/skos-reference/)).

<details>
<summary>The same glossary in JSON-LD</summary>

Save this as `glossary.jsonld` for applications exchanging JSON. `@context` sets vocabulary and language, `@id` identifies resources, and `@type: @id` makes relationship values IRIs ([JSON-LD and RDF](https://www.w3.org/TR/json-ld11/#relationship-to-rdf)).

<!-- generated:jsonld start -->

```json
{
  "@context": {
    "@vocab": "http://www.w3.org/2004/02/skos/core#",
    "@language": "en",
    "ex": "https://example.org/glossary/",
    "inScheme": {
      "@type": "@id"
    },
    "broader": {
      "@type": "@id"
    }
  },
  "@graph": [
    {
      "@id": "ex:BusinessGlossary",
      "@type": "ConceptScheme"
    },
    {
      "@id": "ex:Customer",
      "@type": "Concept",
      "inScheme": "ex:BusinessGlossary",
      "prefLabel": "Customer",
      "altLabel": "Buyer",
      "definition": "A person or organization that purchases goods or services."
    },
    {
      "@id": "ex:Order",
      "@type": "Concept",
      "inScheme": "ex:BusinessGlossary",
      "prefLabel": "Order",
      "altLabel": "Purchase order",
      "definition": "A request to purchase goods or services."
    },
    {
      "@id": "ex:CompletedOrder",
      "@type": "Concept",
      "inScheme": "ex:BusinessGlossary",
      "prefLabel": "Completed order",
      "altLabel": "Fulfilled order",
      "definition": "An order for which all goods or services have been delivered.",
      "broader": "ex:Order"
    }
  ]
}
```

<!-- generated:jsonld end -->

</details>

## Do I need an ontology for AI agents or text-to-SQL?

Start with shared definitions when names are the problem. Keep metric calculations and joins in a semantic layer. Add OWL (Web Ontology Language) when your application needs logical inference ([OWL overview](https://www.w3.org/TR/owl2-overview/)).

| Your problem                                                     | What to use                                                                                                                                                  | What you must still supply                                                         |
| ---------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------- |
| “How do I calculate revenue, and which tables join?”             | A semantic layer. [Apache Ossie](./apache-ossie.md) exchanges metric SQL, joins, and aggregation rules.                                                      | Correct source mappings and tested queries.                                        |
| “Does buyer mean customer, and which orders count as completed?” | SKOS: names, synonyms, definitions, and hierarchy.                                                                                                           | Links from terms to the relevant data. SKOS does not define executable metric SQL. |
| “An order cannot be both cancelled and completed.”               | OWL: declare CancelledOrder and CompletedOrder classes with no shared members ([class disjointness](https://www.w3.org/TR/owl2-primer/#Class_Disjointness)). | Software that applies OWL rules (a reasoner), and tests.                           |
| “Every concept must have a definition.”                          | SHACL (Shapes Constraint Language): checks on an RDF graph.                                                                                                  | Shapes encoding your requirements, as below.                                       |

## How do I keep and validate a glossary in git?

Keep one concept per block and review these rules:

- Use at most one preferred label per language, and put synonyms in `altLabel` ([S14](https://www.w3.org/TR/skos-reference/#S14)). Tag labels consistently, although SKOS permits untagged labels.
- Do not reuse the same literal, including its language tag, across `prefLabel`, `altLabel`, and `hiddenLabel` on one resource ([S13](https://www.w3.org/TR/skos-reference/#S13)).
- Do not mark a pair `related` if either concept is an ancestor of the other, even through several hierarchy steps ([S27](https://www.w3.org/TR/skos-reference/#S27)).
- Preserve a concept's IRI when its label changes. Use stable IRIs for shared concepts rather than a blank node: an unnamed node, local to one file ([RDF identifiers](https://www.w3.org/TR/rdf11-concepts/#section-blank-nodes)).

First check syntax with [RDFLib](https://rdflib.readthedocs.io/en/7.6.0/intro_to_parsing/):

```bash
python -m venv rdf-check
source rdf-check/bin/activate
python -m pip install rdflib==7.6.0
python -c 'from rdflib import Graph; g = Graph().parse("glossary.ttl", format="turtle"); print(f"Parsed {len(g)} triples")'
```

The example prints `Parsed 17 triples` and exits `0`. Invalid Turtle raises a parse error and exits nonzero. Parsing does not check the rules above.

Save these starter shapes as `glossary-shapes.ttl`. Every concept needs at least one language-tagged preferred label, at most one per language tag (`sh:uniqueLang`), and at least one definition. This allows English and German labels together without requiring every possible language ([SHACL unique languages](https://www.w3.org/TR/shacl/#UniqueLangConstraintComponent)).

<!-- generated:shapes start -->

```turtle
PREFIX sh: <http://www.w3.org/ns/shacl#>
PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
PREFIX ex: <https://example.org/shapes/>

ex:ConceptShape a sh:NodeShape ;
    sh:targetClass skos:Concept ;
    sh:targetSubjectsOf skos:inScheme ;
    sh:property [ sh:path skos:prefLabel ; sh:minCount 1 ; sh:datatype rdf:langString ; sh:uniqueLang true ] ;
    sh:property [ sh:path skos:definition ; sh:minCount 1 ] .
```

<!-- generated:shapes end -->

Run [pySHACL 0.40.2's CLI](https://github.com/RDFLib/pySHACL/tree/v0.40.2#command-line-use):

```bash
python -m pip install pyshacl==0.40.2
pyshacl -s glossary-shapes.ttl -f human glossary.ttl
```

A pass prints `Conforms: True` and exits `0`. A failure prints `Conforms: False`, lists the offending node, property, and constraint, and exits `1`. Adding a second English preferred label or removing a definition fails. Run the parse check and SHACL validation in CI. These starter shapes don't check the reused-label or `related` rules; review those by hand, or add a SHACL-SPARQL constraint.

## How do I import the glossary into DataHub?

Install the [`rdf` source](../generated/ingestion/sources/rdf.md) extra in its own virtual environment, not the one you used for pySHACL: it needs RDFLib 6.3.2, and pySHACL 0.40.2 needs 7.3 or later. If the glossary is in git, add both environment folders to `.gitignore`. If `rdf-check` is still active, run `deactivate` first.

```bash
python -m venv datahub-rdf
source datahub-rdf/bin/activate
python -m pip install 'acryl-datahub[rdf]'
```

Save this as `recipe.yml`, set the server to your instance, and supply `DATAHUB_GMS_TOKEN`:

```yaml
source:
  type: rdf
  config:
    source: glossary.ttl
    dialect: default
    stateful_ingestion:
      enabled: false
sink:
  type: datahub-rest
  config:
    server: http://localhost:8080 # DataHub Cloud: https://<your-instance>.acryl.io/gms
    token: "${DATAHUB_GMS_TOKEN}" # Settings > Access Tokens > Generate Personal Access Token
```

See [personal access tokens](../authentication/personal-access-tokens.md) for permissions and setup, then run `datahub ingest -c recipe.yml` in the `datahub-rdf` environment. `dialect` accepts `default` (SKOS), `fibo`, or `generic` (mixed SKOS/OWL). Omitting it enables auto-detection. To check the import, open **Govern > Glossary** in DataHub and look for the three terms.

The example creates three terms inside Term Groups `example.org` → `glossary`, derived from the IRI host and path. `ConceptScheme` and `inScheme` do not create groups. The term's **Related Terms** tab shows `broader`/`narrower` parents as **Inherits** relationships, separate from the group tree ([term relationships](../features/feature-guides/ontology/relating-glossary-terms.md)).

The importer selects the first nonempty `prefLabel` returned by the parser, then falls back to `rdfs:label`, with no language preference. Give each concept one preferred label for predictable naming. **A term whose label is under three characters (such as `AR`) is skipped without a warning**, as is a term with no label. Definitions come from `skos:definition`, then `rdfs:comment`. Alternative labels become custom properties.

Re-runs update the same term IDs while the IRIs stay unchanged. The recipe explicitly disables stateful ingestion, so removed terms remain. To soft-delete terms missing from the next successful run, set `stateful_ingestion.enabled: true` and a stable top-level `pipeline_name`, retaining the default `remove_stale_metadata: true`. Deletion safeguards still apply ([stateful ingestion](../../metadata-ingestion/docs/dev_guides/stateful.md)).

**Use distinct IRI paths for DataHub.** For ordinary HTTP IRIs, the importer drops fragments when deriving term IDs: `https://example.org/glossary#Customer` and `https://example.org/glossary#Order` map to the same term. Use `/glossary/Customer` and `/glossary/Order` as above.

## How do agents use your glossary?

Once imported, terms help agents only when they're attached to data. Attach terms to datasets and columns so an agent can connect business names to physical data. A term's ID is its IRI's host and path joined by dots: `https://example.org/glossary/Customer` becomes `example.org.glossary.Customer`. To attach one column, adapt the [Python SDK column example](../../metadata-ingestion/examples/library/dataset_add_column_term.py):

```python
from datahub.sdk import DataHubClient, DatasetUrn, GlossaryTermUrn

client = DataHubClient.from_env()
dataset = client.entities.get(DatasetUrn(platform="snowflake", name="my_db.my_schema.orders", env="PROD"))
dataset["customer_id"].add_term(GlossaryTermUrn("example.org.glossary.Customer"))
client.entities.update(dataset)
```

Use `dataset.add_term(...)` instead to label the whole dataset. To tag many dbt models at once, put the term in each column's `meta` and map it with the dbt source's `column_meta_mapping` and its `add_term` operation ([dbt meta mappings](../generated/ingestion/sources/dbt.md#dbt-meta-automated-mappings)). Through DataHub's [Model Context Protocol (MCP) server](../features/feature-guides/mcp.md#tools), an agent can `search` for terms and datasets, then call `get_entities`: request `fields=["description", "properties"]` for a term's definition and custom properties, or `fields=["glossaryTerms", "schemaMetadata"]` for a dataset's term assignments and schema. Columns expose term names in `glossaryTerms` or, for differing UI edits, `editedGlossaryTerms`. Reading Customer's `Buyer` synonym and a column's Customer assignment gives an agent evidence to connect “buyers” to `customer_id`.

## SKOS vs OWL: what do the rules mean?

SKOS describes **concepts people name**. OWL describes **classes of things and rules about them**. Declaring Customer a `skos:Concept` creates a glossary entry, not an OWL class containing customer records ([SKOS concepts](https://www.w3.org/TR/skos-reference/#L896)).

`broader` links direct parents: A broader B and B broader C do not imply A broader C ([SKOS hierarchy](https://www.w3.org/TR/skos-reference/#L2413)). DataHub shows those direct parents. You do not need `broaderTransitive` for DataHub: its RDF importer reads `broader` and `narrower`, not `broaderTransitive` or OWL's `rdfs:subClassOf`.

## RDF 1.2: should I use it yet?

Not for a shared glossary: SKOS needs no RDF 1.2 features, and no RDF 1.2 document is a W3C Recommendation yet. RDF 1.2 N-Triples, a simpler format with one triple per line, became a Candidate Recommendation Snapshot on December 22, 2026, and W3C doesn't expect it to become a Recommendation before January 26, 2027 ([status section](https://www.w3.org/TR/2026/CR-rdf12-n-triples-20261222/#sotd)). Turtle 1.2 is still a Working Draft ([versions](#versions-and-status)).

RDFLib 7.6.0 rejects RDF 1.2's triple terms, annotation blocks, and version directives. When your tools support the 1.2 features you need, announce `VERSION "1.2"` ([Turtle version directive](https://www.w3.org/TR/rdf12-turtle/#sec-version)). Older RDF-star examples may not match RDF 1.2, where a triple term can only be the object of another triple. Check which model a tool supports ([RDF 1.2 triple terms](https://www.w3.org/TR/rdf12-concepts/#section-triple-terms)).

## Versions and status

<!-- generated:versions start -->

| Document                                                                                 | Publication date | W3C status                     | Use it?                            |
| ---------------------------------------------------------------------------------------- | ---------------- | ------------------------------ | ---------------------------------- |
| [RDF 1.1 Concepts](https://www.w3.org/TR/2014/REC-rdf11-concepts-20140225/)              | 2014-02-25       | Recommendation                 | Use as the data model.             |
| [Turtle 1.1](https://www.w3.org/TR/2014/REC-turtle-20140225/)                            | 2014-02-25       | Recommendation                 | Use for glossary files.            |
| [RDF 1.2 Concepts](https://www.w3.org/TR/2026/CRD-rdf12-concepts-20261116/)              | 2026-11-16       | Candidate Recommendation Draft | Test tool support first.           |
| [JSON-LD 1.1](https://www.w3.org/TR/2020/REC-json-ld11-20200716/)                        | 2020-07-16       | Recommendation                 | Use for JSON APIs.                 |
| [SKOS Reference](https://www.w3.org/TR/2009/REC-skos-reference-20090818/)                | 2009-08-18       | Recommendation                 | Use for glossaries and taxonomies. |
| [OWL 2 Overview, second edition](https://www.w3.org/TR/2012/REC-owl2-overview-20121211/) | 2012-12-11       | Recommendation                 | When you need formal logic.        |
| [SHACL](https://www.w3.org/TR/2017/REC-shacl-20170720/)                                  | 2017-07-20       | Recommendation                 | Use for graph validation.          |

<details>
<summary>More W3C documents</summary>

| Document                                                                               | Publication date | W3C status                        | Use it?                           |
| -------------------------------------------------------------------------------------- | ---------------- | --------------------------------- | --------------------------------- |
| [RDF 1.1 Semantics](https://www.w3.org/TR/2014/REC-rdf11-mt-20140225/)                 | 2014-02-25       | Recommendation                    | For inference implementations.    |
| [RDF Schema 1.1](https://www.w3.org/TR/2014/REC-rdf-schema-20140225/)                  | 2014-02-25       | Recommendation                    | Basic classes and properties.     |
| [RDF 1.2 Semantics](https://www.w3.org/TR/2026/CRD-rdf12-semantics-20261217/)          | 2026-12-17       | Candidate Recommendation Draft    | Test tool support first.          |
| [Turtle 1.2](https://www.w3.org/TR/2026/WD-rdf12-turtle-20261218/)                     | 2026-12-18       | Working Draft                     | Wait for parser support.          |
| [RDF 1.2 N-Triples](https://www.w3.org/TR/2026/CR-rdf12-n-triples-20261222/)           | 2026-12-22       | Candidate Recommendation Snapshot | Test tool support first.          |
| [RDF 1.2 N-Quads](https://www.w3.org/TR/2026/WD-rdf12-n-quads-20261218/)               | 2026-12-18       | Working Draft                     | Test tool support first.          |
| [RDF 1.2 TriG](https://www.w3.org/TR/2026/WD-rdf12-trig-20261126/)                     | 2026-11-26       | Working Draft                     | Test tool support first.          |
| [RDF 1.2 Schema](https://www.w3.org/TR/2026/WD-rdf12-schema-20261123/)                 | 2026-11-23       | Working Draft                     | Test tool support first.          |
| [RDF 1.2 XML Syntax](https://www.w3.org/TR/2026/WD-rdf12-xml-20261210/)                | 2026-12-10       | Working Draft                     | Test tool support first.          |
| [What's New in RDF 1.2](https://www.w3.org/TR/2026/DNOTE-rdf12-new-20260714/)          | 2026-07-14       | Draft Note                        | Incomplete; don't rely on it yet. |
| [RDF 1.2 Primer](https://www.w3.org/TR/2026/DNOTE-rdf12-primer-20261204/)              | 2026-12-04       | Draft Note                        | Introduction to the draft.        |
| [RDF 1.2 Interoperability](https://www.w3.org/TR/2026/DNOTE-rdf12-interop-20260723/)   | 2026-07-23       | Draft Note                        | Implementation guidance.          |
| [SHACL 1.2 Core](https://www.w3.org/TR/2026/WD-shacl12-core-20261217/)                 | 2026-12-17       | Working Draft                     | Check validator support.          |
| [RDF Dataset Canonicalization 1.0](https://www.w3.org/TR/2024/REC-rdf-canon-20240521/) | 2024-05-21       | Recommendation                    | Canonical comparison and hashing. |

</details>

<!-- generated:versions end -->

<!-- generated:checked start -->

Last checked against [W3C publications](https://www.w3.org/groups/wg/rdf-star/publications/) and the linked Recommendations: 2026-12-30.

<!-- generated:checked end -->
