"""Regression checks for SKOS integrity and equivalent generated RDF examples."""

from __future__ import annotations

import contextlib
import io
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml
from rdflib import Graph, Literal, URIRef
from rdflib.namespace import SKOS
from rdflib.plugins.parsers.notation3 import BadSyntax

import generate
from checks.rdf import check_equivalent, check_graph, check_shapes, parse_graph

PREFIXES = """PREFIX skos: <http://www.w3.org/2004/02/skos/core#>
PREFIX ex: <https://example.org/>
"""


class RDFTest(unittest.TestCase):
    def errors(self, text: str) -> list[str]:
        return check_graph(Graph().parse(data=PREFIXES + text, format="turtle"))

    def test_labels_check_literals_and_languages_not_only_text(self) -> None:
        valid = '''ex:Customer skos:prefLabel "Customer"@en, "Kunde"@de ;
            skos:altLabel "Customer"@en-GB, "Buyer"@en .'''
        self.assertEqual(self.errors(valid), [])
        for triple, rule in [
            ('skos:prefLabel "Customer"@en, "Buyer"@EN', "S14"),
            ('skos:prefLabel "Customer"@en ; skos:altLabel "Customer"@en', "S13"),
            ('skos:altLabel "Buyer"@en ; skos:hiddenLabel "Buyer"@en', "S13"),
            ('skos:prefLabel "Customer"@en ; skos:hiddenLabel "Customer"@en', "S13"),
            ('skos:prefLabel "Customer"', "LANG"),
            ('skos:altLabel "Buyer"', "LANG"),
            ('skos:hiddenLabel ex:Customer', "LANG"),
        ]:
            with self.subTest(triple=triple):
                self.assertTrue(any(error.startswith(rule) for error in self.errors(f"ex:Customer {triple} .")))
        # Untagged labels are a separate authoring policy, not themselves a S13 clash.
        self.assertFalse(any(error.startswith("S13") for error in self.errors(
            'ex:Customer skos:prefLabel "Customer"@en ; skos:altLabel "Customer" .'
        )))

    def test_s27_includes_ancestors_inverse_links_and_mapping_subproperties(self) -> None:
        for hierarchy in [
            "ex:A skos:broader ex:B .",
            "ex:B skos:narrower ex:A .",
            "ex:A skos:broader ex:C . ex:C skos:broader ex:B .",
            "ex:B skos:narrower ex:C . ex:C skos:narrower ex:A .",
            "ex:A skos:broaderTransitive ex:B .",
            "ex:B skos:narrowerTransitive ex:A .",
            "ex:A skos:broadMatch ex:B .",
            "ex:B skos:narrowMatch ex:A .",
        ]:
            for relation in ("ex:A skos:related ex:B .", "ex:B skos:related ex:A .",
                             "ex:A skos:relatedMatch ex:B ."):
                with self.subTest(hierarchy=hierarchy, relation=relation):
                    self.assertTrue(any(error.startswith("S27") for error in self.errors(hierarchy + relation)))
        self.assertEqual(self.errors("ex:A skos:broader ex:B ; skos:related ex:C ."), [])
        # Cycles terminate; broader alone need not be irreflexive under SKOS.
        self.assertEqual(self.errors("ex:A skos:broader ex:B . ex:B skos:broader ex:A ."), [])

    def test_examples_are_equivalent_and_checked_in_both_formats(self) -> None:
        root = generate.ROOT / "examples/rdf"
        shapes = root / "glossary-shapes.ttl"
        check_equivalent(root / "glossary.ttl", root / "glossary.jsonld", shapes)
        with tempfile.TemporaryDirectory() as directory:
            altered = Path(directory) / "glossary.jsonld"
            original = (root / "glossary.jsonld").read_text()
            altered.write_text(original.replace('"Buyer"', '"Purchaser"'))
            with self.assertRaisesRegex(ValueError, "different RDF graphs"):
                check_equivalent(root / "glossary.ttl", altered, shapes)
            altered.write_text(original.replace('"Buyer"', '"Customer"'))
            with self.assertRaisesRegex(ValueError, "S13"):
                check_equivalent(root / "glossary.ttl", altered, shapes)
            altered.write_text("{broken json")
            with self.assertRaises(ValueError):
                parse_graph(altered, "json-ld")
            altered.write_text('ex:Customer skos:prefLabel "Customer" .')
            with self.assertRaises(ValueError):
                parse_graph(altered, "turtle")

    def test_starter_shapes_accept_multilingual_labels_and_reject_missing_fields(self) -> None:
        root = generate.ROOT / "examples/rdf"
        shapes = root / "glossary-shapes.ttl"
        customer = URIRef("https://example.org/glossary/Customer")
        graph = Graph().parse(root / "glossary.ttl", format="turtle")
        graph.add((customer, SKOS.prefLabel, Literal("Kunde", lang="de")))
        check_shapes(graph, shapes)
        for predicate, value, component in [
            (SKOS.prefLabel, Literal("Buyer", lang="EN"), "UniqueLangConstraintComponent"),
            (SKOS.prefLabel, None, "MinCountConstraintComponent"),
            (SKOS.definition, None, "MinCountConstraintComponent"),
        ]:
            with self.subTest(predicate=predicate, value=value):
                invalid = Graph().parse(root / "glossary.ttl", format="turtle")
                if value is None:
                    invalid.remove((customer, predicate, None))
                else:
                    invalid.add((customer, predicate, value))
                with self.assertRaisesRegex(ValueError, component):
                    check_shapes(invalid, shapes)

    def test_starter_shapes_check_untyped_concepts_in_a_scheme(self) -> None:
        root = generate.ROOT / "examples/rdf"
        shapes = root / "glossary-shapes.ttl"
        untyped = URIRef("https://example.org/glossary/Refund")
        graph = Graph().parse(root / "glossary.ttl", format="turtle")
        graph.add((untyped, SKOS.inScheme, URIRef("https://example.org/glossary/BusinessGlossary")))
        with self.assertRaisesRegex(ValueError, "MinCountConstraintComponent"):
            check_shapes(graph, shapes)

    def test_malformed_shapes_raise_value_error(self) -> None:
        root = generate.ROOT / "examples/rdf"
        graph = Graph().parse(root / "glossary.ttl", format="turtle")
        with tempfile.TemporaryDirectory() as directory:
            broken = Path(directory) / "shapes.ttl"
            broken.write_text("this is not turtle")
            with self.assertRaisesRegex(ValueError, "shapes.ttl"):
                check_shapes(graph, broken)

    def test_versions_keep_secondary_documents_collapsed(self) -> None:
        config = yaml.safe_load((generate.ROOT / "versions/rdf.yaml").read_text())
        visible, collapsed = generate.versions_table(config).split("<details>")
        self.assertEqual(visible.count("\n| ["), 7)
        self.assertEqual(collapsed.count("\n| ["), 14)
        self.assertIn("[RDF 1.2 Concepts]", visible)
        self.assertIn("[RDF 1.1 Semantics]", collapsed)
        for version in config["versions"]:
            self.assertEqual((visible + collapsed).count(f"[{version['label']}]"), 1)

    def test_pinned_parser_rejects_rdf12_features(self) -> None:
        for text in [
            'VERSION "1.2"\n<urn:a> <urn:b> <urn:c> .',
            'ex:A skos:related <<( ex:B skos:related ex:C )>> .',
            'ex:A skos:related ex:B {| skos:note "Approved" |} .',
        ]:
            with self.subTest(text=text), self.assertRaises(BadSyntax):
                Graph().parse(data=PREFIXES + text, format="turtle")

    def test_generation_checks_drift_and_rejects_invalid_examples(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            repo = Path(directory)
            root = repo / "standards"
            (root / "versions").mkdir(parents=True)
            shutil.copytree(generate.ROOT / "examples/rdf", root / "examples/rdf")
            config = yaml.safe_load((generate.ROOT / "versions/rdf.yaml").read_text())
            config["page"] = "page.md"
            (root / "versions/rdf.yaml").write_text(yaml.safe_dump(config))
            page = repo / "page.md"
            page.write_text((generate.REPO / "docs/standards/rdf.md").read_text())
            with patch.object(generate, "ROOT", root), patch.object(generate, "REPO", repo), contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertTrue(generate.generate("rdf", check=True))
                for old in ('PREFIX skos:', '"@context"', 'sh:uniqueLang true', '<summary>More W3C documents</summary>', '2014-02-25', f': {config["last_checked"]}.'):
                    original = page.read_text()
                    stale = original.replace(old, "stale", 1)
                    page.write_text(stale)
                    self.assertFalse(generate.generate("rdf", check=True))
                    self.assertEqual(page.read_text(), stale)
                    self.assertTrue(generate.generate("rdf", check=False))
                    self.assertEqual(page.read_text(), original)
                source = root / "examples/rdf/glossary.ttl"
                original = source.read_text()
                source.write_text(original.replace('    skos:definition "A person or organization that purchases goods or services."@en .', '    skos:note "Missing definition"@en .'))
                with self.assertRaisesRegex(ValueError, "SHACL"):
                    generate.generate("rdf", check=True)
                source.write_text(original)
                source.write_text(source.read_text().replace('"Buyer"@en', '"Customer"@en'))
                with self.assertRaisesRegex(ValueError, "S13"):
                    generate.generate("rdf", check=True)
                config["examples"].pop()
                with self.assertRaises(ValueError):
                    generate.rdf_blocks(config)

    def test_catalog_row_comes_from_rdf_manifest(self) -> None:
        catalog = generate.catalog_table()
        self.assertEqual(catalog.count("[RDF / SKOS / OWL / SHACL]"), 1)
        self.assertIn("[RDF / SKOS / OWL / SHACL](rdf.md)", catalog)
        self.assertIn("[RDF 1.1 Concepts]", catalog)


if __name__ == "__main__":
    unittest.main()
