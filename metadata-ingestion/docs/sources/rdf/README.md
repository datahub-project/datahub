## Overview

This connector ingests RDF (Resource Description Framework) ontologies into DataHub, with a focus on **business glossaries**. It extracts glossary terms, term hierarchies, and relationships from RDF files using standard vocabularies like SKOS, OWL, and RDFS.

The RDF ingestion source processes RDF/OWL ontologies in various formats (Turtle, RDF/XML, JSON-LD, N3, N-Triples) and converts them to DataHub entities. It supports loading RDF from files, folders, URLs, and comma-separated file lists.

## Concept Mapping

This ingestion source maps the following Source System Concepts to DataHub Concepts:

| Source Concept                   | DataHub Concept                                                        | Notes                                                                                              |
| -------------------------------- | ---------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| `skos:Concept`                   | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | With the `default` and `generic` dialects. Definition from `skos:definition`, else `rdfs:comment`. |
| `owl:Class`                      | [Glossary Term](../../metamodel/entities/glossaryTerm.md) (subtype: —) | With the `fibo` and `generic` dialects.                                                            |
| IRI path hierarchy               | [Glossary Node](../../metamodel/entities/glossaryNode.md) (subtype: —) | Path segments create the glossary node hierarchy.                                                  |
| `parent_glossary_node`           | [Glossary Node](../../metamodel/entities/glossaryNode.md) (subtype: —) | Opt-in parent node for the whole hierarchy; created when given as a name (default `None`).         |
| `skos:broader` / `skos:narrower` | `glossaryRelatedTerms` (`isRelatedTerms`)                              | Both are written child → parent on the narrower term.                                              |
