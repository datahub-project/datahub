import json
import logging
import re
import unicodedata
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from datahub.ingestion.source.powerbi.rest_api_wrapper.data_classes import (
    DataflowQuery,
)
from datahub.ingestion.source.powerbi.rest_api_wrapper.fabric_resolver import (
    DefinitionPart,
)

logger = logging.getLogger(__name__)

# Parts of a Dataflow Gen2 definition (format-agnostic getDefinition).
MASHUP_PART_SUFFIX = "mashup.pq"
QUERY_METADATA_PART_SUFFIX = "querymetadata.json"

KEY_QUERIES_METADATA = "queriesMetadata"
KEY_LOAD_ENABLED = "loadEnabled"

SECTION_KEYWORD = "section"
SHARED_KEYWORD = "shared"
LET_KEYWORD = "let"
IN_KEYWORD = "in"

STRING_QUOTE = '"'
QUOTED_IDENTIFIER_PREFIX = '#"'
STATEMENT_TERMINATOR = ";"
LINE_COMMENT = "//"
BLOCK_COMMENT_START = "/*"
BLOCK_COMMENT_END = "*/"
ATTRIBUTE_OPEN = "["
ATTRIBUTE_CLOSE = "]"
ASSIGNMENT = "="
BINDING_INDENT = "    "
BINDING_SEPARATOR = ",\n"
# How much of an unrecognised member is kept for the report context.
FAILED_MEMBER_EXCERPT = 80

# Unicode categories of the M identifier grammar: a name starts with a letter
# or an underscore, and continues with letters, digits, connecting
# punctuation, combining marks (Hindi and Thai vowel signs, for example) or
# formatting characters. `re` has no class for combining marks, so plain
# identifiers are scanned by category instead of matched with a pattern.
_IDENTIFIER_START_CATEGORIES = frozenset({"Lu", "Ll", "Lt", "Lm", "Lo", "Nl"})
_IDENTIFIER_PART_CATEGORIES = _IDENTIFIER_START_CATEGORIES | frozenset(
    {"Nd", "Pc", "Mn", "Mc", "Cf"}
)
IDENTIFIER_UNDERSCORE = "_"
IDENTIFIER_DOT = "."
_QUOTED_IDENTIFIER = re.compile(r'#"((?:[^"]|"")*)"')


@dataclass
class SectionMember:
    name: str
    expression: str
    is_shared: bool


@dataclass
class SectionDocument:
    members: List[SectionMember] = field(default_factory=list)
    # Excerpts of statements that are not `[attrs] [shared] name = expr`.
    failed_members: List[str] = field(default_factory=list)


@dataclass
class ParsedDataflow:
    queries: List[DataflowQuery] = field(default_factory=list)
    # True when a mashup.pq part was present, could be tokenised and held at
    # least one statement, even if some (or all) of its members did not parse.
    has_mashup: bool = False
    # Paths of parts that were present but could not be parsed.
    failed_parts: List[str] = field(default_factory=list)
    failed_members: List[str] = field(default_factory=list)


def parse_dataflow_definition(parts: List[DefinitionPart]) -> ParsedDataflow:
    parsed = ParsedDataflow()
    section: Optional[SectionDocument] = None
    load_flags: Dict[str, bool] = {}
    for part in parts:
        lowered = part.path.lower()
        if lowered.endswith(MASHUP_PART_SUFFIX):
            try:
                section = parse_section_document(part.text)
            except ValueError as e:
                logger.debug("Unparseable mashup part %s: %s", part.path, e)
                parsed.failed_parts.append(part.path)
        elif lowered.endswith(QUERY_METADATA_PART_SUFFIX):
            try:
                load_flags = _load_flags_from_query_metadata(part.text)
            except (json.JSONDecodeError, TypeError, AttributeError) as e:
                logger.debug("Unparseable query metadata %s: %s", part.path, e)
                parsed.failed_parts.append(part.path)
    if section is None:
        return parsed
    # A section with no statements at all (`section Section1;`) defines
    # nothing; treat it as a definition failure, not an empty dataflow.
    parsed.has_mashup = bool(section.members or section.failed_members)
    parsed.failed_members = section.failed_members
    parsed.queries = [
        DataflowQuery(
            name=member.name,
            expression=member.expression,
            is_shared=member.is_shared,
            load_enabled=load_flags.get(member.name),
        )
        for member in section.members
    ]
    return parsed


def _load_flags_from_query_metadata(text: str) -> Dict[str, bool]:
    body = json.loads(text)
    queries = body.get(KEY_QUERIES_METADATA) or {}
    flags: Dict[str, bool] = {}
    for name, metadata in queries.items():
        if isinstance(metadata, dict) and isinstance(
            metadata.get(KEY_LOAD_ENABLED), bool
        ):
            flags[name] = metadata[KEY_LOAD_ENABLED]
    return flags


def parse_section_document(text: str) -> SectionDocument:
    """Split a Power Query section document (``section Section1; shared A =
    ...; B = ...;``) into its member queries.

    Statements are separated by top-level ``;``; semicolons inside string
    literals, quoted identifiers and comments are not separators. A member
    may carry an attribute record (``[StagingDefinition = ...]``) before the
    optional ``shared`` keyword. Statements that are not members are
    collected in ``failed_members`` rather than failing the document; only
    an untokenisable document (unterminated string or comment) raises.
    """
    document = SectionDocument()
    for statement in _split_statements(text):
        stripped = statement.strip()
        if not stripped or _starts_with_keyword(stripped, SECTION_KEYWORD):
            continue
        member = _parse_member(stripped)
        if member is None:
            document.failed_members.append(stripped[:FAILED_MEMBER_EXCERPT])
            continue
        document.members.append(member)
    return document


def _starts_with_keyword(text: str, keyword: str) -> bool:
    return text.startswith(keyword) and (
        len(text) == len(keyword) or text[len(keyword)].isspace()
    )


def _skip_string(text: str, index: int) -> int:
    """``index`` points at the opening quote; returns the index just past the
    closing quote. A doubled quote is an escaped quote in M."""
    index += 1
    while index < len(text):
        if text[index] == STRING_QUOTE:
            if index + 1 < len(text) and text[index + 1] == STRING_QUOTE:
                index += 2
                continue
            return index + 1
        index += 1
    raise ValueError("Unterminated string literal")


def _split_statements(text: str) -> List[str]:
    """Top-level statements of the document, with comments removed."""
    statements: List[str] = []
    current: List[str] = []
    index = 0
    length = len(text)
    while index < length:
        char = text[index]
        if char == STRING_QUOTE:
            end = _skip_string(text, index)
            current.append(text[index:end])
            index = end
            continue
        if text.startswith(LINE_COMMENT, index):
            newline = text.find("\n", index)
            index = length if newline < 0 else newline
            continue
        if text.startswith(BLOCK_COMMENT_START, index):
            end = text.find(BLOCK_COMMENT_END, index + len(BLOCK_COMMENT_START))
            if end < 0:
                raise ValueError("Unterminated block comment")
            # M treats a comment as a token separator: without the space,
            # shared/*x*/Name would read as the identifier sharedName.
            current.append(" ")
            index = end + len(BLOCK_COMMENT_END)
            continue
        if char == STATEMENT_TERMINATOR:
            statements.append("".join(current))
            current = []
        else:
            current.append(char)
        index += 1
    tail = "".join(current)
    if tail.strip():
        statements.append(tail)
    return statements


def _skip_attribute_record(text: str, index: int) -> int:
    """``index`` points at ``[``; returns the index just past the matching
    ``]``, honouring nested records and strings."""
    depth = 0
    while index < len(text):
        char = text[index]
        if char == STRING_QUOTE:
            index = _skip_string(text, index)
            continue
        if char == ATTRIBUTE_OPEN:
            depth += 1
        elif char == ATTRIBUTE_CLOSE:
            depth -= 1
            if depth == 0:
                return index + 1
        index += 1
    raise ValueError("Unterminated attribute record")


def _parse_member(statement: str) -> Optional[SectionMember]:
    index = 0
    if statement.startswith(ATTRIBUTE_OPEN):
        try:
            index = _skip_attribute_record(statement, 0)
        except ValueError:
            # Only this statement is malformed; the caller records it in
            # failed_members and keeps the rest of the section.
            return None
    rest = statement[index:].lstrip()
    is_shared = _starts_with_keyword(rest, SHARED_KEYWORD)
    if is_shared:
        rest = rest[len(SHARED_KEYWORD) :].lstrip()

    if rest.startswith(QUOTED_IDENTIFIER_PREFIX):
        match = _QUOTED_IDENTIFIER.match(rest)
        if match is None:
            return None
        name = match.group(1).replace(STRING_QUOTE * 2, STRING_QUOTE)
        rest = rest[match.end() :].lstrip()
    else:
        end = _plain_identifier_length(rest)
        if end == 0:
            return None
        name = rest[:end]
        rest = rest[end:].lstrip()
    if not rest.startswith(ASSIGNMENT):
        return None
    expression = rest[len(ASSIGNMENT) :].strip()
    if not expression:
        return None
    return SectionMember(name=name, expression=expression, is_shared=is_shared)


def quote_identifier(name: str) -> str:
    return f'{QUOTED_IDENTIFIER_PREFIX}{name.replace(STRING_QUOTE, STRING_QUOTE * 2)}"'


def _is_identifier_start(char: str) -> bool:
    return (
        char == IDENTIFIER_UNDERSCORE
        or unicodedata.category(char) in _IDENTIFIER_START_CATEGORIES
    )


def _is_identifier_part(char: str) -> bool:
    return (
        char == IDENTIFIER_DOT
        or unicodedata.category(char) in _IDENTIFIER_PART_CATEGORIES
    )


def _plain_identifier_length(text: str) -> int:
    if not text or not _is_identifier_start(text[0]):
        return 0
    end = 1
    while end < len(text) and _is_identifier_part(text[end]):
        end += 1
    return end


def _references(expression: str, name: str) -> bool:
    if quote_identifier(name) in expression:
        return True
    start = expression.find(name)
    while start != -1:
        end = start + len(name)
        before = expression[start - 1] if start > 0 else ""
        after = expression[end] if end < len(expression) else ""
        if not (before and (before == "#" or _is_identifier_part(before))) and not (
            after and _is_identifier_part(after)
        ):
            return True
        start = expression.find(name, start + 1)
    return False


def bindings_used_by(bindings: Dict[str, str], target: str) -> Dict[str, str]:
    """The subset of *bindings* that *target* reaches through query
    references, in their original order. Composing only these keeps the
    per-entity parse proportional to what the entity reads rather than to the
    whole mashup. A name that only appears inside a string literal is kept as
    well; an extra binding is harmless, a missing one loses lineage."""
    reached = {target}
    pending = [target]
    while pending:
        expression = bindings[pending.pop()]
        for name in bindings:
            if name not in reached and _references(expression, name):
                reached.add(name)
                pending.append(name)
    return {name: bindings[name] for name in bindings if name in reached}


def compose_let_expression(bindings: Dict[str, str], target: str) -> str:
    """Wrap the section's queries (name -> expression, ``target`` among them)
    in one ``let`` whose output is ``target``, so a reference from one query
    to another resolves through the normal let-scope lookup of the M
    resolver."""
    lines = [
        f"{BINDING_INDENT}{quote_identifier(name)} = {expression}"
        for name, expression in bindings.items()
    ]
    return (
        f"{LET_KEYWORD}\n{BINDING_SEPARATOR.join(lines)}\n{IN_KEYWORD}\n"
        f"{BINDING_INDENT}{quote_identifier(target)}"
    )
