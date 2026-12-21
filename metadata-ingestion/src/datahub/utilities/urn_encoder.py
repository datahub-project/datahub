import urllib.parse
from typing import List

# NOTE: Frontend relies on encoding these three characters. Specifically, we decode and encode schema fields for column level lineage.
# If this changes, make appropriate changes to datahub-web-react/src/app/lineage/utils/columnLineageUtils.ts
# We also rely on encoding these exact three characters when generating schemaField urns in our graphQL layer. Update SchemaFieldUtils if this changes.
# Also see https://docs.datahub.com/docs/what/urn/#restrictions
RESERVED_CHARS = {",", "(", ")", "␟"}
RESERVED_CHARS_EXTENDED = RESERVED_CHARS.union({"%"})


class UrnEncoder:
    @staticmethod
    def encode_string_array(arr: List[str]) -> List[str]:
        return [UrnEncoder.encode_string(s) for s in arr]

    @staticmethod
    def encode_string(s: str) -> str:
        if not UrnEncoder.contains_reserved_char(s):
            # Fast path for the common case, where no encoding is needed.
            return s
        return "".join(UrnEncoder.encode_char(c) for c in s)

    @staticmethod
    def encode_char(c: str) -> str:
        assert len(c) == 1, "Invalid input, Expected single character"
        return urllib.parse.quote(c) if c in RESERVED_CHARS else c

    @staticmethod
    def contains_reserved_char(value: str) -> bool:
        return bool(set(value).intersection(RESERVED_CHARS))

    @staticmethod
    def contains_extended_reserved_char(value: str) -> bool:
        return bool(set(value).intersection(RESERVED_CHARS_EXTENDED))


# GMS rejects urns longer than this once URL-encoded
# (UrnValidationUtil.URN_NUM_BYTES_LIMIT).
MAX_URN_BYTES = 512


def urn_encoded_length(urn: str) -> int:
    """The urn's length as GMS checks it: URL-encoded the way Java's URLEncoder
    does it."""
    # quote_plus never escapes `~`; URLEncoder writes it as %7E.
    return len(urllib.parse.quote_plus(urn, safe="*")) + 2 * urn.count("~")
