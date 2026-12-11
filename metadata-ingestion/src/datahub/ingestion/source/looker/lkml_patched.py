import pathlib
from typing import List, Tuple, Union

import lkml
import lkml.simple
import lkml.tree

# Patch lkml to support the manifest.lkml files.
# We have to patch both locations because lkml uses a immutable tuple
# instead of a list for this type.
lkml.simple.PLURAL_KEYS = (
    *lkml.simple.PLURAL_KEYS,
    "local_dependency",
    "remote_dependency",
    "constant",
    "override_constant",
)
lkml.tree.PLURAL_KEYS = lkml.simple.PLURAL_KEYS


def load_lkml(path: Union[str, pathlib.Path]) -> dict:
    """Loads a LookML file from disk and returns a dictionary."""

    # Using this method instead of lkml.load directly ensures
    # that our patches to lkml are applied.

    with open(path) as file:
        return lkml.load(file)


def load_lkml_with_declaration_order(
    path: Union[str, pathlib.Path],
) -> Tuple[dict, List[Tuple[str, int]]]:
    """Loads a LookML file and returns ``(parsed_dict, declaration_order)``.

    ``declaration_order`` lists top-level ``include`` and ``view`` items in
    source order as ``(kind, index)`` pairs indexing into ``parsed["includes"]``
    and ``parsed["views"]``.
    """
    with open(path) as file:
        tree = lkml.parse(file.read())

    parsed = lkml.simple.DictVisitor().visit(tree)
    declaration_order: List[Tuple[str, int]] = []
    include_idx = 0
    view_idx = 0
    for item in tree.container.items:
        if isinstance(item, lkml.tree.PairNode) and item.type.value == "include":
            declaration_order.append(("include", include_idx))
            include_idx += 1
        elif isinstance(item, lkml.tree.BlockNode) and item.type.value == "view":
            declaration_order.append(("view", view_idx))
            view_idx += 1

    return parsed, declaration_order
