from typing import Union


def json_at(obj: object, *path: Union[str, int]) -> object:
    """The value at path inside parsed JSON, failing the test if a step is missing."""
    for step in path:
        if isinstance(step, int):
            assert isinstance(obj, list)
            obj = obj[step]
        else:
            assert isinstance(obj, dict)
            obj = obj[step]
    return obj
