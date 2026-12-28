"""Estimate how deeply sqlglot's parser would recurse on a query, before parsing it.

sqlglot is a recursive descent parser. Its mypyc-compiled build does not reliably hit
Python's recursion limit, so deep nesting overflows the C stack and segfaults the whole
process. The tokenizer is iterative, so its output is safe to inspect at any depth.
"""

import dataclasses
from typing import List, Optional, Sequence

import sqlglot
import sqlglot.errors
from sqlglot.tokens import Token, TokenType

_T = TokenType

_CLOSER_BY_BRACKET = {
    _T.L_PAREN: _T.R_PAREN,
    _T.L_BRACKET: _T.R_BRACKET,
    _T.L_BRACE: _T.R_BRACE,
}
_CLOSING_BRACKETS = frozenset(_CLOSER_BY_BRACKET.values())

# Prefix operators, which recurse once per operator: `- - - a`.
_PREFIX_OPERATORS = frozenset(
    {
        _T.DASH,
        _T.PLUS,
        _T.TILDE,
        _T.PIPE_SLASH,
        _T.DPIPE_SLASH,
        _T.PARAMETER,
        _T.DOLLAR,
    }
)
# A long run of these doesn't nest. Any other token repeated back to back may:
# `INTERVAL INTERVAL ...` and `ANY ANY ...` both do.
_FLAT_WHEN_REPEATED = frozenset({_T.STRING, _T.NUMBER, _T.COMMA, _T.SEMICOLON})

# Statements and expressions that nest without brackets: `IF a THEN IF b THEN ...`.
_BLOCKS = frozenset({_T.FOR, _T.SET})
# sqlglot has no token types for these.
_BLOCK_WORDS = frozenset({"IF", "WHILE"})

_JOINS = frozenset({_T.JOIN, _T.STRAIGHT_JOIN})
# A join after one of these never waits for an ON.
_JOIN_WITHOUT_ON = frozenset({_T.CROSS, _T.NATURAL, _T.ARRAY, _T.ASOF})
_JOIN_CONDITIONS = frozenset({_T.ON, _T.USING})

# These end the operand of any NOT before them.
_NOT_BOUNDARIES = frozenset(
    {
        _T.AND,
        _T.OR,
        _T.COMMA,
        _T.SEMICOLON,
        _T.WHEN,
        _T.THEN,
        _T.ELSE,
        _T.SELECT,
        _T.FROM,
        _T.WHERE,
        _T.GROUP_BY,
        _T.HAVING,
        _T.QUALIFY,
        _T.ORDER_BY,
        _T.UNION,
        _T.ON,
    }
)
# These end the FROM clause, and with it any join still waiting for an ON.
_JOIN_BOUNDARIES = frozenset(
    {_T.SEMICOLON, _T.SELECT, _T.WHERE, _T.GROUP_BY, _T.ORDER_BY, _T.UNION}
)

# An operand must follow these, so END here is a column named "end".
_BEFORE_OPERAND = frozenset(
    {
        _T.ALIAS,
        _T.AMP,
        _T.AND,
        _T.BETWEEN,
        _T.CARET,
        _T.CASE,
        _T.COLON,
        _T.COMMA,
        _T.DASH,
        _T.DISTINCT,
        _T.DIV,
        _T.DOLLAR,
        _T.DPIPE,
        _T.ELSE,
        _T.EQ,
        _T.GT,
        _T.GTE,
        _T.ILIKE,
        _T.INTERVAL,
        _T.LIKE,
        _T.LT,
        _T.LTE,
        _T.L_BRACE,
        _T.L_BRACKET,
        _T.L_PAREN,
        _T.MOD,
        _T.NEQ,
        _T.NOT,
        _T.NULLSAFE_EQ,
        _T.OR,
        _T.PARAMETER,
        _T.PIPE,
        _T.PLUS,
        _T.SELECT,
        _T.SLASH,
        _T.STAR,
        _T.THEN,
        _T.TILDE,
        _T.WHEN,
    }
)
# No operand starts with these, so CASE before one is a column named "case".
_AFTER_OPERAND = frozenset(
    {
        _T.ALIAS,
        _T.AND,
        _T.COMMA,
        _T.DCOLON,
        _T.DOT,
        _T.DPIPE,
        _T.ELSE,
        _T.EQ,
        _T.FROM,
        _T.GT,
        _T.GTE,
        _T.IN,
        _T.IS,
        _T.LIKE,
        _T.LT,
        _T.LTE,
        _T.NEQ,
        _T.OR,
        _T.R_BRACE,
        _T.R_BRACKET,
        _T.R_PAREN,
        _T.SEMICOLON,
        _T.SLASH,
        _T.THEN,
    }
)
_NESTED_TYPES = frozenset(sqlglot.Parser.NESTED_TYPE_TOKENS)

# Every token that can change the depth on its own.
_SPECIAL = (
    frozenset(_CLOSER_BY_BRACKET)
    | _CLOSING_BRACKETS
    | _PREFIX_OPERATORS
    | _JOINS
    | _JOIN_CONDITIONS
    | _NOT_BOUNDARIES
    | _JOIN_BOUNDARIES
    | {_T.CASE, _T.END, _T.NOT, _T.BETWEEN, _T.LT, _T.GT}
)


class SqlNestingTooDeepError(sqlglot.errors.ParseError):
    """The query is nested too deeply to parse without risking a stack overflow."""


@dataclasses.dataclass
class _Level:
    """One open bracket, CASE or `ARRAY<`, or the top of the query (closer=None)."""

    closer: Optional[TokenType]
    # Depth of everything outside this level.
    base: int
    # Constructs open directly in this level that have no closing token of their own.
    nots: int = 0
    betweens: int = 0
    joins: int = 0
    blocks: int = 0

    def depth(self) -> int:
        return self.base + self.nots + self.joins + self.blocks


def _is_case_or_end_name(
    token_type: TokenType, previous: Optional[TokenType], following: Optional[TokenType]
) -> bool:
    if token_type == _T.END:
        return previous in _BEFORE_OPERAND or following == _T.DOT
    return following is None or following in _AFTER_OPERAND


class _DepthCounter:
    def __init__(self) -> None:
        self.level = _Level(closer=None, base=0)
        self.levels: List[_Level] = [self.level]
        # Prefix operators and repeated tokens seen since the last operand.
        self.run = 0

    def open(self, closer: TokenType) -> None:
        self.level = _Level(closer=closer, base=self.level.depth() + self.run + 1)
        self.levels.append(self.level)

    def close(self, closer: TokenType) -> bool:
        """Close the innermost level that ends with `closer`, if that is what's open."""
        # A bracket also closes any CASE or `ARRAY<` left open inside it, and END
        # closes any `ARRAY<`.
        implied = (_T.GT,) if closer == _T.END else (_T.GT, _T.END)
        while self.level.closer != closer and self.level.closer in implied:
            self._pop()
        if self.level.closer != closer:
            return False
        self._pop()
        return True

    def _pop(self) -> None:
        self.levels.pop()
        self.level = self.levels[-1]

    def count_brackets_and_operators(
        self, token_type: TokenType, previous: Optional[TokenType]
    ) -> None:
        run = 0
        if token_type in _CLOSER_BY_BRACKET:
            self.open(_CLOSER_BY_BRACKET[token_type])
        elif token_type == _T.CASE and previous != _T.END:
            # The CASE in a procedural `END CASE` closes a block instead.
            self.open(_T.END)
        elif token_type == _T.LT and previous in _NESTED_TYPES:
            self.open(_T.GT)
        elif token_type in _CLOSING_BRACKETS:
            self.close(token_type)
        elif token_type == _T.END:
            if not self.close(_T.END) and self.level.blocks:
                self.level.blocks -= 1
        elif token_type == _T.GT and self.level.closer == _T.GT:
            self.close(_T.GT)
        elif token_type == _T.NOT:
            run = self.run
            # `a IS NOT b` is one operator.
            if previous != _T.IS:
                self.level.nots += 1
        elif token_type in _PREFIX_OPERATORS or (
            token_type == previous and token_type not in _FLAT_WHEN_REPEATED
        ):
            run = self.run + 1
        self.run = run

    def count_joins(self, token_type: TokenType, previous: Optional[TokenType]) -> None:
        level = self.level
        if token_type in _JOINS:
            if previous not in _JOIN_WITHOUT_ON:
                level.joins += 1
        elif token_type in _JOIN_CONDITIONS:
            level.joins = max(0, level.joins - 1)
        elif token_type in _JOIN_BOUNDARIES:
            level.joins = 0

    def end_operands(self, token_type: TokenType) -> None:
        level = self.level
        if token_type == _T.COMMA or token_type == _T.SEMICOLON:
            level.blocks = 0
        if token_type == _T.BETWEEN:
            level.betweens += 1
        elif token_type == _T.AND and level.betweens:
            # This AND belongs to the BETWEEN, so it doesn't end a NOT.
            level.betweens -= 1
        elif token_type in _NOT_BOUNDARIES:
            level.nots = 0
            level.betweens = 0


def nesting_depth(tokens: Sequence[Token]) -> int:
    """Upper estimate of the parser's nesting on these tokens."""
    counter = _DepthCounter()
    max_depth = 0
    previous: Optional[TokenType] = None

    for index, token in enumerate(tokens):
        token_type = token.token_type
        is_name = False
        is_block = False

        if previous == _T.DOT and token_type != _T.DOT:
            # Whatever follows a dot is a name, even if it is spelled like a keyword.
            is_name = True
        elif token_type == _T.CASE or token_type == _T.END:
            is_name = _is_case_or_end_name(
                token_type, previous, _type_at(tokens, index + 1)
            )
        elif token_type in _BLOCKS or (
            token_type == _T.VAR and token.text.upper() in _BLOCK_WORDS
        ):
            # IF(a, b, c) is an ordinary function.
            is_block = _type_at(tokens, index + 1) != _T.L_PAREN

        if is_name or not (
            is_block or token_type in _SPECIAL or token_type == previous
        ):
            counter.run = 0
            previous = _T.VAR if is_name else token_type
            continue

        counter.count_brackets_and_operators(token_type, previous)
        counter.count_joins(token_type, previous)
        if is_block:
            counter.level.blocks += 1
        counter.end_operands(token_type)

        max_depth = max(max_depth, counter.level.depth() + counter.run)
        previous = token_type

    return max_depth


def _type_at(tokens: Sequence[Token], index: int) -> Optional[TokenType]:
    return tokens[index].token_type if index < len(tokens) else None


def check_nesting_depth(tokens: Sequence[Token], limit: int) -> None:
    """Raise SqlNestingTooDeepError if the query is nested more than `limit` deep.

    A limit of 0 turns the check off.
    """
    # Every level takes at least one token.
    if not limit or len(tokens) <= limit:
        return

    depth = nesting_depth(tokens)
    if depth > limit:
        raise SqlNestingTooDeepError(
            f"Query is nested about {depth} levels deep, over the limit of {limit}. "
            "Set DATAHUB_SQL_PARSE_MAX_NESTING_DEPTH to change the limit."
        )
