import re
from typing import Any, Dict, List

from datahub.ingestion.source.powerbi.config import Constant

# The scan returns each Power Query parameter as one of the dataset's
# expressions, its current value followed by a metadata record:
# `"server.example.com" meta [IsParameterQuery=true, Type="Text", ...]`.
# Only literal values are taken: a list, a date, a computed value or text with
# an M escape sequence such as `#(lf)` is left unresolved rather than guessed.
PARAMETER_EXPRESSION_RE = re.compile(
    r'^\s*(?:"(?P<text>(?:[^"]|"")*)"|(?P<literal>-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?|true|false))'
    r"\s+meta\s*\[(?P<meta>.*)\]\s*$",
    re.DOTALL,
)
IS_PARAMETER_QUERY_RE = re.compile(r"\bIsParameterQuery\s*=\s*true\b")
M_ESCAPE_SEQUENCE = "#("


def parse_scan_parameters(expressions: List[Any]) -> Dict[str, str]:
    parameters: Dict[str, str] = {}
    for expression in expressions:
        if not isinstance(expression, dict):
            continue
        name = expression.get(Constant.NAME)
        text = expression.get(Constant.EXPRESSION)
        if not isinstance(name, str) or not isinstance(text, str):
            continue
        match = PARAMETER_EXPRESSION_RE.match(text)
        if match is None or not IS_PARAMETER_QUERY_RE.search(match.group("meta")):
            continue
        value = match.group("text")
        if value is not None and M_ESCAPE_SEQUENCE in value:
            continue
        parameters[name] = (
            value.replace('""', '"') if value is not None else match.group("literal")
        )
    return parameters
