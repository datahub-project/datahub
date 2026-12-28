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
_NESTED_TYPES = frozenset(sqlglot.Parser.NESTED_TYPE_TOKENS)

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
        _T.INTERVAL,
        _T.RLIKE,  # Postgres reads the prefix `~` as this.
    }
)
# A long run of these doesn't nest. Any other token repeated back to back may:
# `ANY ANY ...` and `DESC DESC ...` both do.
_FLAT_WHEN_REPEATED = frozenset(
    {_T.STRING, _T.NUMBER, _T.COMMA, _T.SEMICOLON, _T.BEGIN, _T.COMMIT}
)

# These take everything up to the next boundary as their operand, including more of
# themselves: `NOT a = NOT b = ...`. A comparison ends an ANY but not the others.
_GREEDY_OPERATORS = frozenset({_T.NOT, _T.ANY, _T.INTERVAL, _T.ARROW, _T.PLACEHOLDER})
_COMPARISONS = frozenset(sqlglot.Parser.EQUALITY) | frozenset(sqlglot.Parser.COMPARISON)
# NOT before one of these is part of an infix operator: `a NOT IN (...)`.
_NEGATABLE = frozenset(
    {
        _T.BETWEEN,
        _T.GLOB,
        _T.ILIKE,
        _T.IN,
        _T.IRLIKE,
        _T.LIKE,
        _T.NULL,
        _T.RLIKE,
        _T.SIMILAR_TO,
    }
)

_JOINS = frozenset({_T.JOIN, _T.STRAIGHT_JOIN})
_JOIN_CONDITIONS = frozenset({_T.ON, _T.USING})
_JOIN_MODIFIERS = frozenset(sqlglot.Parser.JOIN_SIDES | sqlglot.Parser.JOIN_KINDS)
# A join with one of these never waits for an ON.
_UNCONDITIONAL_JOINS = frozenset(sqlglot.Parser.JOIN_METHODS | {_T.CROSS})

# These start a new clause, which ends any operand, join or IF before them.
_CLAUSES = frozenset(
    {
        _T.SEMICOLON,
        _T.SELECT,
        _T.WHERE,
        _T.GROUP_BY,
        _T.HAVING,
        _T.QUALIFY,
        _T.ORDER_BY,
        _T.UNION,
        _T.EXCEPT,
        _T.INTERSECT,
        _T.INSERT,
        _T.UPDATE,
        _T.DELETE,
        _T.MERGE,
        _T.CREATE,
        _T.ALTER,
        _T.DROP,
        _T.SET,
    }
)
_OPERAND_BOUNDARIES = _CLAUSES | {
    _T.AND,
    _T.OR,
    _T.COMMA,
    _T.WHEN,
    _T.THEN,
    _T.ELSE,
    _T.FROM,
    _T.JOIN,
    _T.ON,
}
_IF_BOUNDARIES = _CLAUSES | {_T.COMMA, _T.WHEN, _T.FROM, _T.JOIN, _T.ON}
# None of these can appear directly inside a CASE, so the CASE was really a name.
_CASE_BOUNDARIES = _CLAUSES | {_T.COMMA, _T.FROM, _T.JOIN, _T.ON}

# A statement can start after these, as well as at the start of the SQL.
_BEFORE_STATEMENT = frozenset({None, _T.SEMICOLON, _T.BEGIN, _T.THEN, _T.ELSE})

# An operand must follow these, so END here is a column named "end".
_BEFORE_OPERAND = _PREFIX_OPERATORS | {
    _T.ALIAS,
    _T.AMP,
    _T.AND,
    _T.BETWEEN,
    _T.CARET,
    _T.CASE,
    _T.COLON,
    _T.COMMA,
    _T.DISTINCT,
    _T.DIV,
    _T.DPIPE,
    _T.ELSE,
    _T.EQ,
    _T.GT,
    _T.GTE,
    _T.ILIKE,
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
    _T.PIPE,
    _T.SELECT,
    _T.SLASH,
    _T.STAR,
    _T.THEN,
    _T.WHEN,
}
# CASE or IF before one of these is a name, and the parser moves on without looking
# for an operand.
_AFTER_NAME = (
    _CLAUSES
    | _CLOSING_BRACKETS
    | _JOINS
    | _JOIN_CONDITIONS
    | _JOIN_MODIFIERS
    | _UNCONDITIONAL_JOINS
    | {None, _T.ALIAS, _T.COMMA, _T.DCOLON, _T.DOT, _T.FROM, _T.THEN}
)
_AFTER_IF_NAME = _AFTER_NAME | {_T.ELSE, _T.END, _T.STAR}

# Every token that can change the depth on its own. IF and WHILE have no token type.
_SPECIAL = (
    frozenset(_CLOSER_BY_BRACKET)
    | _CLOSING_BRACKETS
    | _PREFIX_OPERATORS
    | _GREEDY_OPERATORS
    | _COMPARISONS
    | _JOINS
    | _JOIN_CONDITIONS
    | _OPERAND_BOUNDARIES
    | {_T.CASE, _T.END, _T.BETWEEN, _T.LT, _T.GT, _T.FOR}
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
    # Each is reset by whatever ends it, so that siblings don't add up.
    greedy: int = 0
    anys: int = 0
    betweens: int = 0
    joins: int = 0
    ifs: int = 0
    fors: int = 0
    # IF in T-SQL and WHILE take in every statement after them, so nothing ends one.
    swallowing: int = 0
    sets: int = 0

    def depth(self) -> int:
        return (
            self.base
            + self.greedy
            + self.anys
            + self.joins
            + self.ifs
            + self.fors
            + self.swallowing
            + self.sets
        )


class _DepthCounter:
    """Follows the parser through the tokens, tracking what it would have open."""

    def __init__(self, tokens: Sequence[Token], dialect: sqlglot.Dialect) -> None:
        self.types = [token.token_type for token in tokens]
        self.tokens = tokens
        self.array_joins = _T.ARRAY in dialect.parser_class.JOIN_KINDS
        self.colon_reads_json = dialect.parser_class.COLON_IS_VARIANT_EXTRACT
        self.if_swallows = not dialect.parser_class.NO_PAREN_IF_COMMANDS
        self.level = _Level(closer=None, base=0)
        self.levels: List[_Level] = [self.level]
        # Prefix operators and repeated tokens seen since the last operand.
        self.run = 0
        self.last_set = 0

    def type_at(self, index: int) -> Optional[TokenType]:
        return self.types[index] if 0 <= index < len(self.types) else None

    def max_depth(self) -> int:
        max_depth = 0
        previous: Optional[TokenType] = None
        for index, token_type in enumerate(self.types):
            if token_type == _T.VAR:
                word = self.tokens[index].text.upper()
                if word not in ("IF", "WHILE") and previous != _T.VAR:
                    self.run = 0
                    previous = token_type
                    continue
            else:
                word = ""
                if token_type not in _SPECIAL and token_type != previous:
                    self.run = 0
                    previous = token_type
                    continue

            if self.is_name(index, token_type, previous):
                self.run = 0
                previous = _T.VAR
                continue

            self.end_operands(token_type)
            self.count_brackets_and_operators(index, token_type, previous)
            if token_type in _JOINS or token_type in _JOIN_CONDITIONS:
                self.count_join(index, token_type)
            elif word or token_type == _T.FOR or token_type == _T.SET:
                self.count_block(index, word or token_type.name, previous)

            max_depth = max(max_depth, self.level.depth() + self.run)
            previous = token_type
        return max_depth

    def is_name(
        self, index: int, token_type: TokenType, previous: Optional[TokenType]
    ) -> bool:
        """Whether a token spelled like a keyword is really a column or table name."""
        if previous == _T.DOT:
            return token_type not in _CLOSER_BY_BRACKET
        if token_type == _T.CASE:
            following = self.type_at(index + 1)
            # `a:case` reads a JSON field in some dialects. The CASE is real in
            # `{'a': CASE ...`, and in `a ? b : CASE ...` in the others.
            is_json_field = (
                self.colon_reads_json
                and previous == _T.COLON
                and self.level.closer != _T.R_BRACE
            )
            return is_json_field or following in _AFTER_NAME
        if token_type == _T.END:
            return previous in _BEFORE_OPERAND or self.type_at(index + 1) == _T.DOT
        return False

    def open(self, closer: TokenType) -> None:
        self.level = _Level(closer=closer, base=self.level.depth() + self.run + 1)
        self.levels.append(self.level)

    def close(self, closer: TokenType) -> bool:
        """Close the innermost level that ends with `closer`, if that is what's open."""
        # A bracket also closes any CASE or `ARRAY<` left open inside it, and END
        # closes any `ARRAY<`.
        implied = (_T.GT,) if closer == _T.END else (_T.GT, _T.END)
        while self.level.closer != closer and self.level.closer in implied:
            self.pop()
        if self.level.closer != closer:
            return False
        self.pop()
        return True

    def pop(self) -> None:
        self.levels.pop()
        self.level = self.levels[-1]

    def end_operands(self, token_type: TokenType) -> None:
        if token_type in _CASE_BOUNDARIES:
            while self.level.closer == _T.END:
                self.pop()

        level = self.level
        if token_type == _T.BETWEEN:
            level.betweens += 1
        elif token_type == _T.AND and level.betweens:
            # This AND belongs to the BETWEEN, so it doesn't end a NOT.
            level.betweens -= 1
        elif token_type in _OPERAND_BOUNDARIES:
            level.greedy = 0
            level.anys = 0
            level.betweens = 0
        elif token_type in _COMPARISONS:
            level.anys = 0
        if token_type in _CLAUSES:
            level.joins = 0
            level.fors = 0
        if token_type == _T.COMMA or (
            token_type in _IF_BOUNDARIES and not self.if_swallows
        ):
            level.ifs = 0
        if token_type in _CLAUSES and token_type != _T.SET or token_type == _T.COMMA:
            level.sets = 0

    def count_brackets_and_operators(
        self, index: int, token_type: TokenType, previous: Optional[TokenType]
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
            if not self.close(_T.END) and self.level.ifs and not self.if_swallows:
                self.level.ifs -= 1
        elif token_type == _T.GT and self.level.closer == _T.GT:
            self.close(_T.GT)
        elif self.is_greedy(index, token_type, previous):
            run = self.run
            if token_type == _T.ANY:
                self.level.anys += 1
            else:
                self.level.greedy += 1
        elif token_type == _T.NOT:
            run = self.run
        elif token_type in _PREFIX_OPERATORS or (
            token_type == previous and token_type not in _FLAT_WHEN_REPEATED
        ):
            run = self.run + 1
        self.run = run

    def is_greedy(
        self, index: int, token_type: TokenType, previous: Optional[TokenType]
    ) -> bool:
        if token_type not in _GREEDY_OPERATORS:
            return False
        following = self.type_at(index + 1)
        if token_type == _T.NOT:
            # `a IS NOT b` and `a NOT IN b` are one operator.
            return previous != _T.IS and (
                following not in _NEGATABLE or previous in _BEFORE_OPERAND
            )
        if token_type == _T.INTERVAL:
            # Without a unit, the value can be a whole expression: `INTERVAL a + b`.
            return following in (_T.PLUS, _T.DASH) or (
                following == _T.VAR
                and self.type_at(index + 2) in (_T.PLUS, _T.DASH, _T.COLLATE)
            )
        if token_type == _T.ARROW:
            return following in _PREFIX_OPERATORS
        if token_type == _T.PLACEHOLDER:
            return following in (_T.AMP, _T.PIPE)
        return True

    def count_join(self, index: int, token_type: TokenType) -> None:
        """Count joins that make the parser look for an ON after the joins inside them."""
        if token_type in _JOIN_CONDITIONS:
            self.level.joins = max(0, self.level.joins - 1)
            return

        # An unnested array needs no ON: `LEFT JOIN UNNEST(a)`.
        if self.type_at(index + 1) == _T.UNNEST:
            return
        modifier = index - 1
        if self.array_joins and self.type_at(modifier) == _T.ARRAY:
            return
        # `NATURAL LEFT OUTER JOIN`
        while self.type_at(modifier) in _JOIN_MODIFIERS - _UNCONDITIONAL_JOINS:
            modifier -= 1
        if self.type_at(modifier) not in _UNCONDITIONAL_JOINS:
            self.level.joins += 1

    def count_block(
        self, index: int, keyword: str, previous: Optional[TokenType]
    ) -> None:
        level = self.level
        starts_statement = previous in _BEFORE_STATEMENT and level.closer != _T.END
        if keyword == "IF":
            if self.is_condition(index + 1):
                if self.if_swallows and (starts_statement or level.swallowing):
                    level.swallowing += 1
                else:
                    level.ifs += 1
        elif keyword == "SET":
            # `SET a = SET b = ...` nests, unlike `SET a = 1 SET b = 2`.
            is_value = previous == _T.EQ or index - self.last_set <= 3
            if level.sets and is_value:
                level.sets += 1
            else:
                level.sets = int(starts_statement)
            self.last_set = index
        elif keyword == "WHILE":
            if starts_statement or level.swallowing:
                level.swallowing += 1
        elif starts_statement or level.fors:
            # The FOR statement, not `FOR UPDATE` or `FOR SYSTEM_TIME`.
            level.fors += 1

    def is_condition(self, index: int) -> bool:
        """Whether an IF is followed by a condition that isn't in brackets."""
        following = self.type_at(index)
        exists = index + 1 if following == _T.NOT else index
        if self.type_at(exists) == _T.EXISTS and self.type_at(exists + 1) != _T.L_PAREN:
            # `DROP TABLE IF EXISTS a`, unlike `IF EXISTS (SELECT ...) THEN`.
            return False
        if self.if_swallows:
            # T-SQL has no IF function, and there IF is a reserved word.
            return following not in _AFTER_NAME - _CLAUSES
        # IF(a, b, c) is an ordinary function.
        return following != _T.L_PAREN and following not in _AFTER_IF_NAME


def nesting_depth(tokens: Sequence[Token], dialect: sqlglot.Dialect) -> int:
    """Estimate how many levels deep the parser would recurse on these tokens."""
    return _DepthCounter(tokens, dialect).max_depth()


def check_nesting_depth(
    tokens: Sequence[Token], dialect: sqlglot.Dialect, limit: int
) -> None:
    """Raise SqlNestingTooDeepError if the query is nested more than `limit` deep.

    A limit of 0 turns the check off.
    """
    # Every level takes at least one token.
    if not limit or len(tokens) <= limit:
        return

    depth = nesting_depth(tokens, dialect)
    if depth > limit:
        raise SqlNestingTooDeepError(
            f"Query is nested about {depth} levels deep, over the limit of {limit}. "
            "Set DATAHUB_SQL_PARSE_MAX_NESTING_DEPTH to change the limit."
        )
