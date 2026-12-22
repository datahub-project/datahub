"""Column ranking, independent of the tool transport.

``LexicalFieldMatcher`` is the default; a host can bind another
``SchemaFieldMatcher`` per server (``register_tools(schema_field_matcher=...)``).
"""

import math
import re
from dataclasses import dataclass
from typing import Protocol, Sequence

from datahub.utilities.urns.field_paths import get_simple_field_path_from_v2_field_path


@dataclass(frozen=True)
class FieldText:
    path: str
    text: tuple[str, ...]


class SchemaFieldMatcher(Protocol):
    def scores(
        self, keywords: Sequence[str], fields: Sequence[FieldText]
    ) -> list[float]:
        """Return one nonnegative score per field, in order; zero means no match.

        Scores are comparable within this call only. The full schema is supplied
        so matchers can use its column frequencies when ranking keywords.
        """
        ...


class SubstringMatcher:
    def scores(
        self, keywords: Sequence[str], fields: Sequence[FieldText]
    ) -> list[float]:
        terms = [keyword.lower() for keyword in keywords]
        return [
            float(
                sum(
                    1
                    for term in terms
                    for text in (field.path, *field.text)
                    if text and term in text.lower()
                )
            )
            for field in fields
        ]


# Short mixed-case abbreviations (YoY, MoM, QoQ, SaaS) are words, not camelCase
# identifiers; splitting them would turn "YoY" into "yo".
_MIXED_CASE_ABBREVIATION = re.compile(r"\b[A-Z][a-z]{1,2}[A-Z]\b")


def identifier_words(text: str) -> list[str]:
    """The lowercase words of an identifier or sentence.

    Splits on separators, camelCase, acronym boundaries and letter/digit changes.
    Keeps stopwords, single letters and non-ASCII letters, which are all valid
    column vocabulary.
    """
    words: list[str] = []
    start = 0
    for index, char in enumerate(text):
        if not char.isalnum():
            if start < index:
                words.append(text[start:index].lower())
            start = index + 1
        elif start < index:
            previous = text[index - 1]
            following = text[index + 1 : index + 2]
            camel_boundary = previous.islower() and char.isupper()
            # Regex word boundaries don't see abbreviations inside identifier
            # segments such as revenue_YoY or revenueYoY.
            if (
                camel_boundary
                and 2 <= index - start <= 3
                and not following.islower()
                and _MIXED_CASE_ABBREVIATION.fullmatch(text[start : index + 1])
            ):
                camel_boundary = False
            acronym_boundary = (
                previous.isupper() and char.isupper() and following.islower()
            )
            # Keep the plural s in IDs and URLs, including IDsCount, without changing
            # the acronym-to-word split in HTTPServer or HTTPStatus.
            if (
                acronym_boundary
                and following == "s"
                and not text[index + 2 : index + 3].islower()
            ):
                acronym_boundary = False
            if (
                previous.isdigit() != char.isdigit()
                or camel_boundary
                or acronym_boundary
            ):
                words.append(text[start:index].lower())
                start = index
    if start < len(text):
        words.append(text[start:].lower())
    return words


def bm25_idf(document_count: int, matching_count: int) -> float:
    """Lucene's BM25 inverse document frequency."""
    return math.log(
        1 + (document_count - matching_count + 0.5) / (matching_count + 0.5)
    )


# status, bonus, analysis and address end in s without being plurals.
_NOT_PLURAL = ("ss", "us", "is")


def _fold(words: Sequence[str]) -> tuple[str, ...]:
    # Short identifier plurals need explicit handling: gas, bus and dns aren't plurals.
    return tuple(
        word[:-1]
        if word in ("ids", "ips")
        or (len(word) > 3 and word.endswith("s") and not word.endswith(_NOT_PLURAL))
        else word
        for word in words
    )


@dataclass(frozen=True)
class _Identifier:
    exact: str
    words: tuple[str, ...]
    joined: str

    @classmethod
    def of(cls, text: str) -> "_Identifier":
        words = identifier_words(text)
        folded = _fold(words)
        return cls(exact="".join(words), words=folded, joined="".join(folded))


def _contains_run(words: tuple[str, ...], query: tuple[str, ...]) -> bool:
    return any(
        words[index : index + len(query)] == query
        for index in range(len(words) - len(query) + 1)
    )


def _grade(
    query: _Identifier, name: _Identifier, texts: Sequence[tuple[str, ...]]
) -> int:
    """How well a keyword matches a column: 4 for its exact name, 3 for the keyword's
    words inside the name's, 2 inside a concatenated name (``contactid``), 1 in the
    column's descriptions, terms or tags, 0 for no match."""
    if not query.exact:
        return 0
    if query.exact == name.exact:
        return 4
    if _contains_run(name.words, query.words):
        return 3
    if len(query.joined) >= 4:
        if query.joined in name.joined:
            return 2
    elif any(
        word.endswith(query.joined) and len(word) - len(query.joined) >= 4
        for word in name.words
    ):
        # This deliberately also admits "invalid" for "id": without a dictionary,
        # concatenated identifiers and natural words are ambiguous.
        return 2
    if any(
        _contains_run(words, query.words)
        or (
            len(query.words) == 1
            and len(query.words[0]) >= 4
            and any(word.startswith(query.words[0]) for word in words)
        )
        for words in texts
    ):
        return 1
    return 0


class LexicalFieldMatcher:
    """Ranks columns by identifier-aware matches, with exact names first.

    Words are split on separators, case changes and letter/digit changes, so
    ``id`` matches ``account_id``, ``accountId`` and ``contactid`` but not
    ``paid_amount``, and a v2 field path or keyword is read as its simple name.
    Each keyword contributes its strongest grade, weighted by how rare it is across
    the schema (BM25 IDF), so repeating a word in documentation can't inflate a
    column and a rare keyword outweighs a common one. A column named exactly by a
    keyword ranks ahead of every other match.

    Chinese, Japanese and Korean compounds written without separators are one word,
    so a short keyword inside one doesn't match, where plain substring matching would.
    """

    def scores(
        self, keywords: Sequence[str], fields: Sequence[FieldText]
    ) -> list[float]:
        queries = [
            _Identifier.of(get_simple_field_path_from_v2_field_path(keyword))
            for keyword in keywords
        ]
        grades: list[list[int]] = []
        for field in fields:
            name = _Identifier.of(get_simple_field_path_from_v2_field_path(field.path))
            texts = [_fold(identifier_words(text)) for text in field.text]
            grades.append([_grade(query, name, texts) for query in queries])
        frequencies = [
            sum(row[index] > 0 for row in grades) for index in range(len(queries))
        ]
        weights = [bm25_idf(len(fields), count) for count in frequencies]
        scores = [
            math.fsum(
                grade * weight for grade, weight in zip(row, weights, strict=True)
            )
            for row in grades
        ]
        # A fixed boost could be overtaken by enough rare keywords, so derive the
        # exact-name tier from this call's maximum.
        exact_boost = max(scores, default=0.0) + 1.0
        return [
            score + exact_boost if 4 in row else score
            for score, row in zip(scores, grades, strict=True)
        ]
