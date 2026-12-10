"""Parse RDF examples and check selected SKOS integrity conditions."""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path

from pyshacl import validate
from rdflib import Graph, Literal
from rdflib.compare import isomorphic
from rdflib.exceptions import ParserError
from rdflib.namespace import SKOS
from rdflib.term import Node


def check_graph(graph: Graph) -> list[str]:
    errors: list[str] = []
    label_properties = (SKOS.prefLabel, SKOS.altLabel, SKOS.hiddenLabel)
    subjects: set[Node] = {subject for prop in label_properties for subject in graph.subjects(prop, None)}
    for subject in sorted(subjects, key=str):
        labels = {prop: set(graph.objects(subject, prop)) for prop in label_properties}
        # S13: all three label properties are pairwise disjoint.
        # https://www.w3.org/TR/skos-reference/#S13
        for index, prop in enumerate(label_properties):
            for other in label_properties[index + 1:]:
                if labels[prop] & labels[other]:
                    errors.append(f"S13 {subject}: {prop} and {other} share a label")

        # S14: at most one preferred label per language tag, not per concept.
        # https://www.w3.org/TR/skos-reference/#S14
        languages: dict[str, set[Node]] = defaultdict(set)
        for label in labels[SKOS.prefLabel]:
            language = label.language if isinstance(label, Literal) else None
            languages[(language or "").lower()].add(label)
        for language, values in sorted(languages.items()):
            if len(values) > 1:
                errors.append(f"S14 {subject}: multiple preferred labels for {language or 'untagged'}")

        # Project authoring policy: tag every label. SKOS permits untagged labels.
        # https://www.w3.org/TR/skos-reference/#labels (§5.6.5)
        for prop, values in labels.items():
            for label in sorted(values, key=str):
                if not isinstance(label, Literal) or not label.language:
                    errors.append(f"LANG {subject}: {prop} needs a language-tagged literal")

    # S27 disjoins related from broaderTransitive, including inferred ancestors.
    # S22/S24/S25 supply transitivity, subproperties, and the narrower inverse.
    # https://www.w3.org/TR/skos-reference/#S27
    # https://www.w3.org/TR/skos-reference/#semantic-relations
    parents: dict[Node, set[Node]] = defaultdict(set)
    for prop in (SKOS.broader, SKOS.broaderTransitive, SKOS.broadMatch):
        for child, parent in graph.subject_objects(prop):
            parents[child].add(parent)
    for prop in (SKOS.narrower, SKOS.narrowerTransitive, SKOS.narrowMatch):
        for parent, child in graph.subject_objects(prop):
            parents[child].add(parent)

    ancestors: dict[Node, set[Node]] = {}
    for child in parents:
        reached: set[Node] = set()
        pending = list(parents[child])
        while pending:
            parent = pending.pop()
            if parent not in reached:
                reached.add(parent)
                pending.extend(parents.get(parent, set()))
        ancestors[child] = reached
    # related is symmetric (S23); mapping properties specialize these relations (S41).
    related = set(graph.subject_objects(SKOS.related)) | set(graph.subject_objects(SKOS.relatedMatch))
    for left, right in sorted(related, key=lambda pair: tuple(map(str, pair))):
        if right in ancestors.get(left, set()) or left in ancestors.get(right, set()):
            errors.append(f"S27 {left}: related and hierarchical with {right}")
    return errors


def parse_graph(path: Path, rdf_format: str) -> Graph:
    if rdf_format not in {"turtle", "json-ld"}:
        raise ValueError(f"Unsupported example format: {rdf_format}")
    # Read locally; the reviewed JSON-LD fixture has an inline context.
    try:
        graph = Graph().parse(data=path.read_text(encoding="utf-8"), format=rdf_format)
    except (SyntaxError, ParserError, ValueError) as error:
        raise ValueError(f"{path}: {error}") from error
    errors = check_graph(graph)
    if errors:
        raise ValueError(f"{path}: " + "; ".join(errors))
    return graph


def check_shapes(graph: Graph, shapes: Path) -> None:
    try:
        shacl_graph = Graph().parse(data=shapes.read_text(encoding="utf-8"), format="turtle")
    except (SyntaxError, ParserError, ValueError) as error:
        raise ValueError(f"{shapes}: {error}") from error
    conforms, _, report = validate(
        data_graph=graph,
        shacl_graph=shacl_graph,
        inference="none",
    )
    if not conforms:
        raise ValueError(f"SHACL validation failed:\n{report}")


def check_equivalent(turtle: Path, json_ld: Path, shapes: Path) -> None:
    turtle_graph = parse_graph(turtle, "turtle")
    json_ld_graph = parse_graph(json_ld, "json-ld")
    for graph in (turtle_graph, json_ld_graph):
        check_shapes(graph, shapes)
    if not isomorphic(turtle_graph, json_ld_graph):
        raise ValueError("Turtle and JSON-LD examples describe different RDF graphs")
