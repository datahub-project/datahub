def escape_percent(name: str) -> str:
    """Escape `%` in a semanticModel or metric id.

    MetricUrn and SemanticModelUrn already percent-encode the reserved `,` `(`
    `)` (UrnEncoder), as for every connector. They leave `%` alone, yet a bare
    `%` (common in measure names such as "Margin %") is not a valid escape once
    the UI decodes the URN from the page URL, so the page fails to open.
    Escaping only `%` keeps the framework encoding for the rest and keeps
    distinct names distinct.
    """
    return name.replace("%", "%25")
