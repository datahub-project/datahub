"""SQL-like filter string parser for DataHub search.

Parses filter strings like::

    platform = snowflake
    platform = snowflake AND env = PROD
    entity_type = dataset AND (platform = snowflake OR platform = bigquery)
    platform IN (snowflake, bigquery) AND NOT env = DEV

Grammar::

    expr       := term (OR term)*
    term       := factor (AND factor)*
    factor     := NOT factor | '(' expr ')' | condition
    condition  := field '=' value
                | field '!=' value
                | field ('>' | '>=' | '<' | '<=') value
                | field IN '(' value (',' value)* ')'
                | field WITHIN value
                | field WITHIN '(' value (',' value)* ')'
                | field IS NULL
                | field IS NOT NULL
    value      := quoted_string | unquoted_token | keyword_as_value

Supported filter fields (case-insensitive, with aliases):
    entity_type (or type), entity_subtype (or subtype), platform, domain,
    container, env (or environment), owner, tag, glossary_term, status,
    data_product (or dataProduct), parent_domain (or parentDomain),
    okf_type, okf_status, okf_bundle, okf_bundle_root, okf_id, okf_stale_after

``type`` is an alias for ``entity_type``: ``type = guide`` filters on entity
type, not on a document's type.  OKF document fields have their own ``okf_*``
aliases, which match case-insensitively (``IEQUAL``).

Known limitations:
    - Field names that collide with SQL keywords (``in``, ``not``, ``and``,
      ``or``, ``within``) cannot be used as field names.  No real DataHub
      fields have these names.
    - ``WITHIN`` is only valid for ``domain``, ``container``, and
      ``parent_document``. It compiles to ``DESCENDANTS_INCL`` (the value
      plus every nested child). ``=`` stays an exact match.
    - ``status`` only accepts a single value (NOT_SOFT_DELETED, ALL, or
      ONLY_SOFT_DELETED) because ``RemovedStatusFilter`` is an enum.
    - LIKE / CONTAINS operators are not supported.
    - The ``container`` filter's ``direct_descendants_only`` flag is not
      expressible in SQL syntax.
    - JSON filters (``{"and": [...]}``) are rejected with a message that shows
      this syntax.
    - Custom (unrecognized) field names preserve the user's original casing;
      built-in fields are normalized case-insensitively.
    - Unquoted values may contain spaces: a run of bare words is joined into a
      single value, so ``subtype = Fact Sheet`` parses.  Quote a value only when
      it contains a ``,`` or ``)`` of its own — dataset URNs carry both, so they
      need quotes inside an ``IN`` list — or, outside an ``IN`` list, when it
      literally contains AND/OR/NOT.  The trade-off is that a missing comma
      inside an ``IN`` list reads as one long value instead of raising; it fails
      closed, matching nothing, rather than returning wrong rows.
    - Over-escaped quoting (``\\"value\\"``, from a caller that escaped the
      quotes a second time while building a JSON string) is read as ordinary
      quoting.  Escapes inside a normally-quoted string keep their meaning.
    - Comparison operators (``>``, ``>=``, ``<``, ``<=``) bypass the typed
      filter classes and emit raw ``_CustomCondition`` rules.  No validation
      is performed on whether the operator makes sense for the field; using
      them on string fields like ``platform`` will produce lexicographic
      comparisons in Elasticsearch, which is rarely useful.
"""

import re
from datetime import datetime, timezone
from enum import Enum
from typing import Callable, List, Sequence, Tuple, Union

from datahub.ingestion.graph.filters import RemovedStatusFilter
from datahub.metadata.urns import ContainerUrn, DocumentUrn
from datahub.sdk.search_filters import (
    Filter,
    _And,
    _EnvFilter,
    _Not,
    _Or,
)
from datahub.sdk.search_filters import (
    FilterDsl as F,
)
from datahub.utilities.urns.error import InvalidUrnError

FILTER_DOCS = """\
FILTER SYNTAX: SQL-like WHERE clause over the fields below. Supports AND, OR,
NOT, parentheses, IN (a, b), WITHIN, comparison (>, >=, <, <=), and IS [NOT] NULL.
  e.g. entity_type = dataset AND env = PROD AND (platform = snowflake OR platform = bigquery)

SUPPORTED FILTER FIELDS:
- entity_type: dataset, dashboard, chart, corp_user, corp_group, dataProduct, etc.
- entity_subtype (or subtype): Table, View, Model, etc.
- platform: snowflake, bigquery, looker, tableau, etc.
- domain, container, tag, glossary_term, owner, parent_document: full URN
  (urn:li:...), found by searching entity_type = domain / container / tag /
  glossaryTerm / corp_user / document
- data_product: full URN; the assets in that data product (DataHub 1.8 and later)
- parent_domain: full URN; with entity_type = domain, the domains directly under it
- env: PROD, DEV, STAGING (only use if explicitly requested)
- status: NOT_SOFT_DELETED, ALL, ONLY_SOFT_DELETED
- deprecated, hasActiveIncidents, hasFailingAssertions: true or false
- columnCount: number of columns (from dataset profiling)
- okf_type, okf_status, okf_bundle, okf_bundle_root, okf_id, okf_stale_after:
  fields of documents with OKF frontmatter (see search_documents). type and
  entity_type are the ENTITY type, not a document's own type.
- lastModifiedAt, createdAt: when the asset was last changed / created in the
  source system (datasets, dashboards, charts, pipelines, containers, etc.)
- lastOperationTime: time of the last write seen in the source's audit logs
  (datasets only)
  Compare time fields to an ISO date, e.g. lastModifiedAt >= 2026-01-31

HIERARCHY (WITHIN): include nested children, not only the exact node. = stays exact.
Full URN required. One URN, or WITHIN (urn1, urn2).
- domain WITHIN urn:li:domain:eng — assets in that domain or any child domain.
  domain = matches only the exact assigned domain.
- container WITHIN urn:li:container:... — that container or any nested container.
  container = matches via browse path, which also includes nested containers.
- parent_document WITHIN urn:li:document:... — documents nested under that
  document, any depth. parent_document = matches only a direct child.

STRUCTURED PROPERTY FILTERS: use structuredProperties.<qualifiedName> as the
field name, where qualifiedName is the ID portion of the structured property URN,
e.g. structuredProperties.io.acryl.privacy.retentionTime = 30. Values are
CASE-SENSITIVE; some properties have fixed allowed values (e.g. "Published"), so
use get_entities on the property URN to check definition.allowedValues.

Double-quote any value containing spaces, =, or parentheses:
  subtype = "Materialized View"
  subtype IN ("Materialized View", Table)\
"""


def parse_filter_string(s: str) -> Filter:
    """Parse a SQL-like filter string into a Filter object.

    Examples::

        parse_filter_string("platform = snowflake")
        parse_filter_string("platform = snowflake AND env = PROD")
        parse_filter_string("platform IN (snowflake, bigquery)")
        parse_filter_string("entity_type = dataset AND (platform = snowflake OR platform = bigquery)")
        parse_filter_string("NOT env = DEV")
        parse_filter_string("tag = urn:li:tag:PII AND owner = urn:li:corpuser:alice")
    """
    if not s or not s.strip():
        raise ValueError("Filter string cannot be empty")

    # Clients that still send a JSON filter would otherwise get an opaque
    # "expected operator after field name" error at position 1.
    if s.lstrip().startswith("{"):
        raise ValueError(
            "JSON filters are not supported. Use the SQL-like filter syntax, e.g. "
            "platform IN (snowflake, bigquery) AND entity_type = dataset"
        )

    tokens = _tokenize(s.strip())
    parser = _Parser(tokens)
    parsed = parser.parse()
    if _compiled_clause_count(parsed) > MAX_COMPILED_CLAUSES:
        raise ValueError(
            f"Filter expands to more than {MAX_COMPILED_CLAUSES} OR clauses: each "
            "AND of OR groups multiplies them. Use field IN (a, b, ...) instead of "
            "OR between values of one field."
        )
    return parsed


# A filter compiles to OR clauses of ANDed conditions, so an AND of OR groups
# multiplies out: ten "(a = 1 OR b = 2)" groups make 1,024 clauses. Counted before
# compiling, so a filter that would expand without bound fails fast instead.
MAX_COMPILED_CLAUSES = 500


def _compiled_clause_count(filter: Filter) -> int:
    if isinstance(filter, _And):
        count = 1
        for child in filter.and_:
            # Stop multiplying once over the limit: the exact excess doesn't matter.
            count = min(count * _compiled_clause_count(child), MAX_COMPILED_CLAUSES + 1)
        return count
    if isinstance(filter, _Or):
        return sum(_compiled_clause_count(child) for child in filter.or_)
    return len(filter.compile())


# ---------------------------------------------------------------------------
# Tokenizer
# ---------------------------------------------------------------------------


class _TokenType(Enum):
    AND = "AND"
    OR = "OR"
    NOT = "NOT"
    IN = "IN"
    WITHIN = "WITHIN"
    EQ = "="
    NEQ = "!="
    GT = ">"
    GTE = ">="
    LT = "<"
    LTE = "<="
    LPAREN = "("
    RPAREN = ")"
    COMMA = ","
    STRING = "STRING"
    EOF = "EOF"


# Token types accepted in value positions (after =, !=, >, etc. and inside IN lists).
# Keywords are included so that unquoted values like "urn:li:tag:NOT" or bare "AND"
# are accepted instead of causing a confusing parse error.
_VALUE_TOKEN_TYPES = {
    _TokenType.STRING,
    _TokenType.AND,
    _TokenType.OR,
    _TokenType.NOT,
    _TokenType.IN,
    _TokenType.WITHIN,
}


class _Token:
    def __init__(self, type: _TokenType, value: str, pos: int):
        self.type = type
        self.value = value
        self.pos = pos

    def __repr__(self) -> str:
        return f"Token({self.type}, {self.value!r})"


_KEYWORDS = {"AND", "OR", "NOT", "IN", "WITHIN"}


def _unescape(s: str) -> str:
    """Process backslash escape sequences in a quoted string value."""
    result: List[str] = []
    i = 0
    while i < len(s):
        if s[i] == "\\" and i + 1 < len(s):
            next_char = s[i + 1]
            if next_char in ("\\", "'", '"'):
                result.append(next_char)
                i += 2
                continue
        result.append(s[i])
        i += 1
    return "".join(result)


def _scan_quoted_value(s: str, i: int) -> Tuple[str, int]:
    """Scan a quoted literal starting at the opening quote at ``i``.

    Returns the unescaped value and the index just past the closing quote.
    Backslash escapes inside the literal are honoured, so ``"a\\"b"`` is a single
    value containing a quote character.
    """
    quote = s[i]
    start = i
    i += 1
    while i < len(s) and s[i] != quote:
        if s[i] == "\\" and i + 1 < len(s):
            i += 2
        else:
            i += 1
    if i >= len(s):
        raise ValueError(f"Unterminated string starting at position {start}")
    return _unescape(s[start + 1 : i]), i + 1


def _scan_escaped_quoted_value(s: str, i: int) -> Tuple[str, int]:
    """Scan an over-escaped quoted literal such as ``\\"Vendor Q&A\\"``.

    ``i`` points at the leading backslash.  Returns the unescaped value and the
    index just past the closing delimiter.

    Callers that assemble the filter inside a JSON string sometimes escape the
    quotes a second time, so the backslashes survive JSON decoding and arrive
    here literally.  A backslash directly before a quote has never been valid
    outside a string — it used to scan as a bare ``\\`` word, after which the
    following quote opened a string whose every ``\\"`` was eaten as an escape,
    running to end-of-input and raising "Unterminated string".  Reading the pair
    as a plain delimiter therefore costs nothing and rescues callers who were
    trying to quote correctly.

    Only a literal that *opens* with a backslash is read this way, so escapes
    inside a normally-quoted string keep their meaning and ``platform = "a\\"b"``
    is unaffected.
    """
    quote = s[i + 1]
    closing = s.find("\\" + quote, i + 2)
    if closing != -1:
        return _unescape(s[i + 2 : closing]), closing + 2
    # Tolerate a bare closing quote (``\\"value"``) rather than failing on a
    # shape whose intent is unambiguous.
    closing = s.find(quote, i + 2)
    if closing == -1:
        raise ValueError(f"Unterminated string starting at position {i}")
    return _unescape(s[i + 2 : closing]), closing + 1


def _tokenize(s: str) -> List[_Token]:
    """Scan ``s`` left-to-right into a flat list of tokens.

    Recognises operators (``=``, ``!=``, ``>``, ``>=``, ``<``, ``<=``),
    parentheses, commas, single/double-quoted strings (with backslash
    escaping), SQL keywords (AND/OR/NOT/IN/WITHIN, case-insensitive), and
    unquoted identifier/value strings.  Unquoted strings break on any
    character in the stop set (whitespace, operators, quotes, etc.).
    """
    tokens: List[_Token] = []
    i = 0
    while i < len(s):
        prev_i = i

        if s[i].isspace():
            i += 1
            continue

        # Two-char operators first (>=, <=, !=), then single-char
        if s[i] == "!" and i + 1 < len(s) and s[i + 1] == "=":
            tokens.append(_Token(_TokenType.NEQ, "!=", i))
            i += 2
        elif s[i] == ">" and i + 1 < len(s) and s[i + 1] == "=":
            tokens.append(_Token(_TokenType.GTE, ">=", i))
            i += 2
        elif s[i] == "<" and i + 1 < len(s) and s[i + 1] == "=":
            tokens.append(_Token(_TokenType.LTE, "<=", i))
            i += 2
        elif s[i] == ">":
            tokens.append(_Token(_TokenType.GT, ">", i))
            i += 1
        elif s[i] == "<":
            tokens.append(_Token(_TokenType.LT, "<", i))
            i += 1
        elif s[i] == "(":
            tokens.append(_Token(_TokenType.LPAREN, "(", i))
            i += 1
        elif s[i] == ")":
            tokens.append(_Token(_TokenType.RPAREN, ")", i))
            i += 1
        elif s[i] == ",":
            tokens.append(_Token(_TokenType.COMMA, ",", i))
            i += 1
        elif s[i] == "=":
            tokens.append(_Token(_TokenType.EQ, "=", i))
            i += 1
        elif s[i] == "\\" and i + 1 < len(s) and s[i + 1] in ('"', "'"):
            start = i
            value, i = _scan_escaped_quoted_value(s, i)
            tokens.append(_Token(_TokenType.STRING, value, start))
        elif s[i] in ('"', "'"):
            start = i
            value, i = _scan_quoted_value(s, i)
            tokens.append(_Token(_TokenType.STRING, value, start))
        else:
            start = i
            while i < len(s) and s[i] not in " \t\n\r()=!<>,'\"":
                i += 1
            if i == start:
                raise ValueError(f"Unexpected character {s[i]!r} at position {i}")
            word = s[start:i]
            upper = word.upper()
            if upper in _KEYWORDS:
                tokens.append(_Token(_TokenType[upper], word, start))
            else:
                tokens.append(_Token(_TokenType.STRING, word, start))

        if i <= prev_i:
            raise ValueError(
                f"Filter parser internal error: stuck at position {prev_i}. "
                f"Please report this bug with your filter string."
            )

    tokens.append(_Token(_TokenType.EOF, "", len(s)))
    return tokens


# ---------------------------------------------------------------------------
# Recursive-descent parser
# ---------------------------------------------------------------------------


class _Parser:
    """Recursive-descent parser that converts a token list into a ``Filter`` tree.

    Operator precedence (lowest to highest): OR, AND, NOT / parentheses.
    See the module docstring for the full grammar.
    """

    def __init__(self, tokens: List[_Token]):
        self.tokens = tokens
        self.pos = 0

    def _peek(self) -> _Token:
        return self.tokens[self.pos]

    def _advance(self) -> _Token:
        token = self.tokens[self.pos]
        self.pos += 1
        return token

    def _expect(self, type: _TokenType) -> _Token:
        token = self._advance()
        if token.type != type:
            raise ValueError(
                f"Expected {type.value} at position {token.pos}, "
                f"got {token.type.value} ({token.value!r})"
            )
        return token

    def _expect_value(self) -> _Token:
        """Expect a value token. Accepts STRING tokens and keyword tokens used as values."""
        token = self._advance()
        if token.type in _VALUE_TOKEN_TYPES:
            return token
        raise ValueError(
            f"Expected value at position {token.pos}, "
            f"got {token.type.value} ({token.value!r})"
        )

    def _expect_condition_value(self, *, in_list: bool = False) -> _Token:
        """Expect a condition value: the whole run of unquoted words, not one token.

        The tokenizer breaks unquoted values on whitespace, so ``subtype = Fact
        Sheet`` arrives as two adjacent STRING tokens. Requiring quotes there is a
        rule callers reliably forget — LLM agents most of all, which send bare
        multi-word subtypes constantly — and it used to fail with a parse error
        pointing at the second word rather than at the missing quotes.

        A run can only ever have been a single value, so join it rather than
        rejecting it. What terminates the run differs by position:

        * Inside ``IN (...)`` the only terminators are ``,`` and ``)``. There is no
          boolean logic between the parens, so AND/OR/NOT are ordinary words there
          and are absorbed: ``IN (Terms AND Conditions, FAQ)`` is two values.
        * Elsewhere ``=`` and the comparison operators take exactly one value, and
          AND/OR/NOT are clause boundaries, so only STRING tokens join and
          ``subtype = Runbook AND platform = notion`` keeps its conjunction.

        Words are joined on a single space, which also collapses runs of
        whitespace. Anything else that follows the run (a stray ``=`` from a
        missing conjunction, an unbalanced paren) still fails in ``parse``.

        Quote a value only when it contains a ``,`` or ``)`` of its own — dataset
        URNs carry both, so they need quotes inside an ``IN`` list.
        """
        first = self._expect_value()
        words = [first.value]
        terminators = _VALUE_TOKEN_TYPES if in_list else {_TokenType.STRING}
        while self._peek().type in terminators:
            words.append(self._advance().value)
        if len(words) == 1:
            return first
        return _Token(_TokenType.STRING, " ".join(words), first.pos)

    def parse(self) -> Filter:
        result = self._parse_expr()
        if self._peek().type != _TokenType.EOF:
            token = self._peek()
            raise ValueError(
                f"Unexpected token at position {token.pos}: {token.value!r}"
            )
        return result

    def _parse_expr(self) -> Filter:
        """expr := term (OR term)*"""
        terms = [self._parse_term()]
        while self._peek().type == _TokenType.OR:
            self._advance()  # consume OR
            terms.append(self._parse_term())
        if len(terms) == 1:
            return terms[0]
        return F.or_(*terms)

    def _parse_term(self) -> Filter:
        """term := factor (AND factor)*"""
        factors = [self._parse_factor()]
        while self._peek().type == _TokenType.AND:
            self._advance()  # consume AND
            factors.append(self._parse_factor())
        if len(factors) == 1:
            return factors[0]
        return F.and_(*factors)

    def _parse_factor(self) -> Filter:
        """factor := NOT factor | '(' expr ')' | condition"""
        if self._peek().type == _TokenType.NOT:
            self._advance()  # consume NOT
            inner = self._parse_factor()
            return _negate_filter(inner)
        elif self._peek().type == _TokenType.LPAREN:
            self._advance()  # consume (
            result = self._parse_expr()
            self._expect(_TokenType.RPAREN)
            return result
        else:
            return self._parse_condition()

    _COMPARISON_OPS: dict = {
        _TokenType.GT: "GREATER_THAN",
        _TokenType.GTE: "GREATER_THAN_OR_EQUAL_TO",
        _TokenType.LT: "LESS_THAN",
        _TokenType.LTE: "LESS_THAN_OR_EQUAL_TO",
    }

    def _parse_condition(self) -> Filter:
        """condition := field op value | field IN (...) | field IS [NOT] NULL"""
        field_token = self._expect(_TokenType.STRING)
        field = _normalize_sp_field(field_token.value)

        if self._peek().type == _TokenType.EQ:
            self._advance()  # consume =
            value = self._expect_condition_value().value
            return _make_filter(field, [value])
        elif self._peek().type == _TokenType.NEQ:
            self._advance()  # consume !=
            value = self._expect_condition_value().value
            return _make_negated_filter(field, [value])
        elif self._peek().type in self._COMPARISON_OPS:
            op_token = self._advance()
            value = self._expect_condition_value().value
            return F.custom_filter(
                _resolve_range_field(field),
                self._COMPARISON_OPS[op_token.type],
                _range_values(field, [value]),
            )
        elif self._peek().type == _TokenType.IN:
            self._advance()  # consume IN
            return _make_filter(field, self._parse_value_list(field, "IN"))
        elif self._peek().type == _TokenType.WITHIN:
            self._advance()  # consume WITHIN
            if self._peek().type == _TokenType.LPAREN:
                values = self._parse_value_list(field, "WITHIN")
            else:
                values = [self._expect_condition_value().value]
            return _make_within_filter(field, values)
        elif (
            self._peek().type == _TokenType.STRING
            and self._peek().value.upper() == "IS"
        ):
            return self._parse_is_null(field)
        else:
            raise ValueError(
                f"Expected =, !=, >, >=, <, <=, IN, WITHIN, or IS after field name at position {self._peek().pos}"
            )

    def _parse_value_list(self, field: str, keyword: str) -> List[str]:
        """``'(' value (',' value)* ')'`` after IN or WITHIN."""
        lparen = self._expect(_TokenType.LPAREN)
        if self._peek().type == _TokenType.RPAREN:
            # Reached by a caller that interpolated a list which turned out to be
            # empty. The generic "expected value, got )" is accurate and tells
            # them nothing about what to do instead.
            raise ValueError(
                f"Empty {keyword} list for field {field!r} at position {lparen.pos}: "
                f"{keyword} needs at least one value. An empty list usually means the "
                f"values were computed and came back empty — drop the condition "
                f"rather than sending it, since {keyword} () cannot match anything."
            )
        values = [self._expect_condition_value(in_list=True).value]
        while self._peek().type == _TokenType.COMMA:
            self._advance()  # consume comma
            values.append(self._expect_condition_value(in_list=True).value)
        self._expect(_TokenType.RPAREN)
        return values

    def _parse_is_null(self, field: str) -> Filter:
        """Parse IS NULL or IS NOT NULL after the field name."""
        self._advance()  # consume IS
        negated = False
        if self._peek().type == _TokenType.NOT:
            self._advance()  # consume NOT
            negated = True
        null_token = self._expect_value()
        if null_token.value.upper() != "NULL":
            raise ValueError(
                f"Expected NULL at position {null_token.pos}, got {null_token.value!r}"
            )
        return _make_exists_filter(field, negated=negated)


# ---------------------------------------------------------------------------
# Filter construction helpers
# ---------------------------------------------------------------------------

_SP_FIELD_WITH_URN_PREFIX = "structuredProperties.urn:li:structuredProperty:"


def _normalize_sp_field(field: str) -> str:
    """Extract qualifiedName when a structured property URN is used instead.

    The LLM knows to use ``structuredProperties.<qualifiedName>`` but may
    confuse the qualifiedName with the full URN, producing e.g.::

        structuredProperties.urn:li:structuredProperty:io.acryl.foo = bar

    This strips the URN wrapper, yielding ``structuredProperties.io.acryl.foo``.
    """
    if field.startswith(_SP_FIELD_WITH_URN_PREFIX):
        return f"structuredProperties.{field[len(_SP_FIELD_WITH_URN_PREFIX) :]}"
    return field


# Map of user-facing field names (case-insensitive) to canonical names.
# Used by _make_filter to dispatch to typed Filter classes (e.g. _PlatformFilter).
# Unrecognized fields fall through to _CustomCondition with the raw field name.
_FIELD_MAP = {
    "entity_type": "entity_type",
    "type": "entity_type",
    "entity_subtype": "entity_subtype",
    "subtype": "entity_subtype",
    "platform": "platform",
    "domain": "domain",
    "container": "container",
    "env": "env",
    "environment": "env",
    "owner": "owner",
    "tag": "tag",
    "glossary_term": "glossary_term",
    "parent_document": "parent_document",
    "parentdocument": "parent_document",
    "data_product": "data_product",
    "dataproduct": "data_product",
    "dataproducts": "data_product",
    "parent_domain": "parent_domain",
    "parentdomain": "parent_domain",
    "status": "status",
    # Boolean filter fields
    "deprecated": "deprecated",
    "hasactiveincidents": "hasActiveIncidents",
    "has_active_incidents": "hasActiveIncidents",
    "hasfailingassertions": "hasFailingAssertions",
    "has_failing_assertions": "hasFailingAssertions",
    # DataHub-native field name aliases so that LLMs familiar with the
    # internal model still route through typed filter classes instead of
    # falling through to the raw custom-filter passthrough.
    "_entitytype": "entity_type",
    "typenames": "entity_subtype",
    "domains": "domain",
    "owners": "owner",
    "tags": "tag",
    "glossaryterms": "glossary_term",
}


# Index fields of an asset's data product (DataProducts aspect) and of a domain's
# parent domain (DomainProperties.parentDomain).
_DATA_PRODUCT_INDEX_FIELD = "dataProduct"
_PARENT_DOMAIN_INDEX_FIELD = "parentDomain"
_DATA_PRODUCT_URN_PREFIX = "urn:li:dataProduct:"
_DOMAIN_URN_PREFIX = "urn:li:domain:"

# Maps canonical field names to their Elasticsearch index field names.
# Needed only for EXISTS conditions (IS NULL / IS NOT NULL) where we bypass
# the typed Filter classes and emit raw SearchFilterRule directly.
# For = / != / IN, the typed classes handle the mapping internally
# (e.g. _PlatformFilter adds ".keyword" to the platform field).
_BACKEND_FIELD_MAP = {
    "entity_type": "_entityType",
    "entity_subtype": "typeNames",
    "platform": "platform.keyword",
    "domain": "domains",
    "container": "browsePathV2",
    "owner": "owners",
    "tag": "tags",
    "glossary_term": "glossaryTerms",
    "parent_document": "parentDocument",
    "data_product": _DATA_PRODUCT_INDEX_FIELD,
    "parent_domain": _PARENT_DOMAIN_INDEX_FIELD,
    "deprecated": "deprecated",
    "hasActiveIncidents": "hasActiveIncidents",
    "hasFailingAssertions": "hasFailingAssertions",
}


# OKF document fields: user-facing alias -> index fields. A value matches when
# any of the fields equals it, ignoring case (IEQUAL): frontmatter values are
# free-form, so "Guide" and "guide" should find the same documents.
_OKF_FIELD_MAP = {
    "okf_type": ("okfType",),
    "okf_status": ("okfStatus",),
    "okf_bundle": ("okfBundleLocation",),
    "okf_bundle_root": ("okfBundleRootPath",),
    "okf_id": ("okfConceptId", "okfDeclaredId"),
}

# OKF fields that hold numbers (epoch milliseconds), matched exactly and usable
# with comparison operators.
_OKF_RANGE_FIELD_MAP = {
    "okf_stale_after": "okfStaleAfter",
}


def _resolve_range_field(field: str) -> str:
    """Map a numeric alias (okf_stale_after) to its index field; others pass through."""
    return _OKF_RANGE_FIELD_MAP.get(field.lower(), field)


def _range_values(field: str, values: Sequence[str]) -> List[str]:
    """Values for a numeric alias as epoch ms: an ISO date or time (UTC unless it has
    an offset) is converted, since agents compare dates more reliably than epoch ms.
    Other fields' values pass through."""
    if field.lower() not in _OKF_RANGE_FIELD_MAP:
        return list(values)
    out = []
    for value in values:
        # A date first: 20260131 is a basic-format date, not 20 seconds after 1970.
        # Eight digits are always meant as a date, so one that is not a real day
        # (20261331) is an error rather than a time in early 1970.
        try:
            moment = datetime.fromisoformat(value)
        except ValueError:
            if re.fullmatch(r"-?\d+", value) and len(value.lstrip("-")) != 8:
                out.append(value)
                continue
            raise ValueError(
                f"{field} takes a date (2026-01-31) or epoch milliseconds, "
                f"not {value!r}"
            ) from None
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        out.append(str(int(moment.timestamp() * 1000)))
    return out


# OKF treats a document without a status as stable.
_OKF_DEFAULT_STATUS = "stable"


def _is_okf_document() -> Filter:
    # Every OKF document has a conceptId; documents that are not (or no longer)
    # OKF have none.
    return F.custom_filter("okfConceptId", "EXISTS", [])


def _okf_without_status() -> Filter:
    """An OKF document that declares no status, which OKF reads as stable."""
    return F.and_(
        F.not_(F.custom_filter("okfStatus", "EXISTS", [])), _is_okf_document()
    )


def _make_okf_filter(
    alias: str, index_fields: Sequence[str], values: Sequence[str]
) -> Filter:
    conditions: List[Filter] = [
        F.custom_filter(f, "IEQUAL", list(values)) for f in index_fields
    ]
    if alias == "okf_status" and any(
        v.strip().lower() == _OKF_DEFAULT_STATUS for v in values
    ):
        conditions.append(_okf_without_status())
    if len(conditions) == 1:
        return conditions[0]
    return F.or_(*conditions)


def _make_exists_filter(field: str, negated: bool) -> Filter:
    """Create an EXISTS or NOT EXISTS filter for IS NOT NULL / IS NULL.

    Args:
        field: User-facing field name (e.g. "glossary_term")
        negated: True for IS NOT NULL (field EXISTS), False for IS NULL (field NOT EXISTS)
    """
    okf_fields = _OKF_FIELD_MAP.get(field.lower())
    if okf_fields:
        exists = [F.custom_filter(f, "EXISTS", []) for f in okf_fields]
        if negated:
            # IS NOT NULL: any of the fields exists
            return exists[0] if len(exists) == 1 else F.or_(*exists)
        # IS NULL: none of the fields exists
        missing = [F.not_(e) for e in exists]
        return missing[0] if len(missing) == 1 else F.and_(*missing)
    field = _resolve_range_field(field)

    normalized = _FIELD_MAP.get(field.lower())

    if normalized == "env":
        # env maps to two backend fields (origin, env); EXISTS on either means "has env"
        origin_exists = F.custom_filter("origin", "EXISTS", [])
        env_exists = F.custom_filter("env", "EXISTS", [])
        if negated:
            # IS NOT NULL: origin EXISTS OR env EXISTS
            return F.or_(origin_exists, env_exists)
        else:
            # IS NULL: NOT origin EXISTS AND NOT env EXISTS
            return F.and_(F.not_(origin_exists), F.not_(env_exists))

    if normalized == "status":
        raise ValueError("IS NULL / IS NOT NULL is not supported for the status field")

    backend_field = _BACKEND_FIELD_MAP.get(normalized or "", field)
    exists_filter = F.custom_filter(backend_field, "EXISTS", [])
    if negated:
        # IS NOT NULL → field EXISTS
        return exists_filter
    else:
        # IS NULL → NOT field EXISTS
        return F.not_(exists_filter)


_BOOLEAN_FIELDS = {"deprecated", "hasActiveIncidents", "hasFailingAssertions"}


def _normalize_boolean(value: str, field: str) -> str:
    """Validate and normalize a boolean filter value to lowercase."""
    lower = value.lower()
    if lower not in ("true", "false"):
        raise ValueError(
            f"Invalid value {value!r} for boolean field {field!r}: expected 'true' or 'false'"
        )
    return lower


def _make_boolean_filter(field: str, value: str) -> Filter:
    return F.custom_filter(field, "EQUAL", [_normalize_boolean(value, field)])


def _make_filter(field: str, values: Union[List[str], Sequence[str]]) -> Filter:
    """Create a typed Filter from a field name and values."""
    normalized = _FIELD_MAP.get(field.lower())

    if normalized == "entity_type":
        # values contains runtime strings from user input, but EntityTypeName is a
        # Literal[...] union for static analysis only. The actual normalization and
        # validation happens inside flexible_entity_type_to_graphql at filter compile time.
        return F.entity_type(values)  # type: ignore[arg-type]
    elif normalized == "entity_subtype":
        return F.entity_subtype(values)
    elif normalized == "platform":
        return F.platform(values)
    elif normalized == "domain":
        return F.custom_filter(
            "domains", "EQUAL", _prefixed_urns(values, _DOMAIN_URN_PREFIX, "domain")
        )
    elif normalized == "container":
        return F.container(values)
    elif normalized == "env":
        return F.env(values)
    elif normalized == "owner":
        return F.owner(values)
    elif normalized == "tag":
        return F.tag(values)
    elif normalized == "glossary_term":
        return F.glossary_term(values)
    elif normalized == "parent_document":
        return F.custom_filter(
            "parentDocument",
            "EQUAL",
            _validated_urns(values, DocumentUrn.from_string, "parent_document"),
        )
    elif normalized == "data_product":
        return F.custom_filter(
            _DATA_PRODUCT_INDEX_FIELD,
            "EQUAL",
            _prefixed_urns(values, _DATA_PRODUCT_URN_PREFIX, "data_product"),
        )
    elif normalized == "parent_domain":
        return F.custom_filter(
            _PARENT_DOMAIN_INDEX_FIELD,
            "EQUAL",
            _prefixed_urns(values, _DOMAIN_URN_PREFIX, "parent_domain"),
        )
    elif normalized == "status":
        if len(values) != 1:
            raise ValueError("Status filter must have exactly one value")
        return F.soft_deleted(RemovedStatusFilter(values[0]))
    elif normalized in _BOOLEAN_FIELDS:
        if len(values) != 1:
            raise ValueError(f"{normalized} filter must have exactly one value")
        return _make_boolean_filter(normalized, values[0])
    elif field.lower() in _OKF_FIELD_MAP:
        return _make_okf_filter(field.lower(), _OKF_FIELD_MAP[field.lower()], values)
    else:
        return F.custom_filter(
            _resolve_range_field(field), "EQUAL", _range_values(field, values)
        )


def _prefixed_urns(values: Sequence[str], prefix: str, field: str) -> List[str]:
    """The values, each required to be a ``prefix`` URN with a non-empty id.

    A prefix check rather than a URN parse: legacy ids can hold a comma or
    parentheses that the parser rejects or rewrites, and the index matches them as
    stored.
    A bare name is not given the prefix: it would match nothing without an error,
    and under != exclude nothing.
    """
    urns: List[str] = []
    for value in values:
        # Quoted values keep their spaces; no URN starts or ends with one.
        urn = value.strip()
        if not urn.startswith(prefix) or not urn[len(prefix) :].strip():
            raise ValueError(
                f"{field} requires a full URN ({prefix}<id>), got {value!r}; find "
                "it with search first"
            )
        urns.append(urn)
    return urns


def _validated_urns(
    values: Sequence[str], parse: Callable[[str], object], field: str
) -> List[str]:
    """Parse each value as a URN, or raise ValueError naming the field."""
    validated: List[str] = []
    for value in values:
        try:
            validated.append(str(parse(value)))
        except InvalidUrnError as exc:
            raise ValueError(
                f"{field} requires a full URN (urn:li:...), got {value!r}"
            ) from exc
    return validated


def _make_within_filter(field: str, values: Sequence[str]) -> Filter:
    """Compile WITHIN to DESCENDANTS_INCL so search expands nested children.

    GMS appends ``.keyword`` and the domain, container, and parent-document
    rewriters expand a ``DESCENDANTS_INCL`` terms query to the seed URN plus
    nested children. Domain and container then match assets in that node or a
    child. ``parentDocument`` matches documents whose parent is the seed or a
    descendant of it.
    """
    normalized = _FIELD_MAP.get(field.lower())
    if normalized == "domain":
        urns = _prefixed_urns(values, _DOMAIN_URN_PREFIX, "domain")
        return F.custom_filter("domains", "DESCENDANTS_INCL", urns)
    if normalized == "container":
        urns = _validated_urns(values, ContainerUrn.from_string, "container")
        return F.custom_filter("container", "DESCENDANTS_INCL", urns)
    if normalized == "parent_document":
        urns = _validated_urns(values, DocumentUrn.from_string, "parent_document")
        return F.custom_filter("parentDocument", "DESCENDANTS_INCL", urns)
    raise ValueError(
        f"WITHIN is only supported for domain, container, and parent_document, "
        f"not {field!r}. Use = for an exact match."
    )


def _negate_filter(inner: Filter) -> Filter:
    """Negate a filter, pushing the NOT down to single conditions.

    _Not.validate_not() rejects filters that compile to multiple OR clauses, such
    as ``a OR b``, an _EnvFilter (origin and env fields), or an AND over either.
    De Morgan's laws move the negation inward until each F.not_ wraps a filter
    that compiles to one clause: NOT(A OR B) = NOT A AND NOT B, and
    NOT(A AND B) = NOT A OR NOT B.
    """
    if isinstance(inner, _EnvFilter):
        return _negate_env_filter(inner.env)
    if isinstance(inner, _Not):
        return inner.not_
    if isinstance(inner, _Or):
        return F.and_(*(_negate_filter(f) for f in inner.or_))
    if isinstance(inner, _And):
        return F.or_(*(_negate_filter(f) for f in inner.and_))
    return F.not_(inner)


def _make_negated_filter(field: str, values: Union[List[str], Sequence[str]]) -> Filter:
    """Create a negated filter (for != operator)."""
    normalized = _FIELD_MAP.get(field.lower())
    if normalized == "env":
        return _negate_env_filter(list(values))
    return _negate_filter(_make_filter(field, values))


def _negate_env_filter(values: List[str]) -> Filter:
    """Negate an env filter using De Morgan's law.

    NOT (origin = X OR env = X) becomes (origin != X AND env != X).
    Each F.not_ wraps a single-OR-clause _CustomCondition, which _Not accepts.
    F.and_ then combines them via Cartesian product into one AND clause.
    """
    return F.and_(
        F.not_(F.custom_filter("origin", "EQUAL", list(values))),
        F.not_(F.custom_filter("env", "EQUAL", list(values))),
    )
