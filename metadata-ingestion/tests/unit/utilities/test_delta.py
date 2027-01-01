from datahub.utilities.delta import delta_type_to_hive_type


def test_delta_map_type() -> None:
    assert (
        delta_type_to_hive_type(
            {
                "type": "map",
                "keyType": "string",
                "valueType": "integer",
                "valueContainsNull": True,
            }
        )
        == "map<string,integer>"
    )


def test_delta_map_type_nested() -> None:
    # Map inside a struct field and inside an array element.
    assert (
        delta_type_to_hive_type(
            {
                "type": "struct",
                "fields": [
                    {
                        "name": "m",
                        "type": {
                            "type": "map",
                            "keyType": "string",
                            "valueType": "long",
                            "valueContainsNull": True,
                        },
                        "nullable": True,
                        "metadata": {},
                    }
                ],
            }
        )
        == "struct<m:map<string,long>>"
    )
    assert (
        delta_type_to_hive_type(
            {
                "type": "array",
                "elementType": {
                    "type": "map",
                    "keyType": "integer",
                    "valueType": {
                        "type": "array",
                        "elementType": "string",
                        "containsNull": True,
                    },
                    "valueContainsNull": True,
                },
                "containsNull": True,
            }
        )
        == "array<map<integer,array<string>>>"
    )
