import pytest

from datahub.utilities.urn_encoder import UrnEncoder, urn_encoded_length


@pytest.mark.parametrize(
    "name",
    [
        "test-database.test-schema.test-table",
        "test_database.test$schema.test+table",
        "test&database.%testschema.test*table",
    ],
)
def test_encode_string_without_reserved_chars_no_change(name):
    assert UrnEncoder.encode_string(name) == name


@pytest.mark.parametrize(
    "name",
    [
        "test-database,test-schema,test-table",
        "test_database,(test$schema),test+table",
        "test&database.test(schema.test*table",
    ],
)
def test_encode_string_with_reserved_chars(name):
    assert UrnEncoder.encode_string(name) == name.replace(",", "%2C").replace(
        "(", "%28"
    ).replace(")", "%29")


def test_urn_encoded_length_matches_java_url_encoder() -> None:
    # Java's URLEncoder escapes `~` and leaves `*` alone; GMS measures that.
    assert urn_encoded_length("a~b") == len("a%7Eb")
    assert urn_encoded_length("a*b c") == len("a*b+c")
    assert urn_encoded_length("(a,b)") == len("%28a%2Cb%29")
