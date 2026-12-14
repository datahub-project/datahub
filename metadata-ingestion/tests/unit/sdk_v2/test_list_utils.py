import pytest

from datahub.errors import ItemNotFoundError
from datahub.sdk._utils import remove_list_unique


def test_remove_list_unique_removes_adjacent_duplicates() -> None:
    items = ["a", "b", "b", "c", "b"]
    remove_list_unique(items, key=lambda x: x, item="b")
    assert items == ["a", "c"]


def test_remove_list_unique_missing() -> None:
    items = ["a"]
    remove_list_unique(items, key=lambda x: x, item="z")
    assert items == ["a"]
    with pytest.raises(ItemNotFoundError):
        remove_list_unique(items, key=lambda x: x, item="z", missing_ok=False)
